// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestInsertScreentestResets(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := "00000000-0000-0000-0000-000000000001"
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)

	scriptName := TouchlessPipelineScriptName
	entrypointName := "screentest_pipeline_main"
	createdBy := "test-workflow"
	nodeIDs := []string{"S0000000001", "S0000000002"}
	// Pinned to a fixed past instant so that any regression to DB now() shows up as a
	// large, unambiguous diff rather than a sub-millisecond skew.
	resetAt := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	if err := insertScreentestResets(ctx, pool, createdBy, insertScreentestResetsArgs{
		Scope:             PipelineScope{ScriptName: scriptName, EntrypointName: entrypointName},
		DatacenterNodeIDs: nodeIDs,
		ResetAt:           resetAt,
	}); err != nil {
		t.Fatalf("insertScreentestResets: %v", err)
	}

	rows, err := pool.Query(ctx, `
		SELECT datacenter_node_id, script_name, entrypoint_name, created_by, reset_at
		FROM screentest_pipeline_resets
		WHERE tenant_uuid = $1
		ORDER BY datacenter_node_id`, tenantUUID)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	type row struct {
		id, script, entrypoint, by string
		at                         time.Time
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.script, &r.entrypoint, &r.by, &r.at); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("want 2 rows, got %d", len(got))
	}
	for _, r := range got {
		if r.script != scriptName {
			t.Errorf("script_name: want %q, got %q", scriptName, r.script)
		}
		if r.entrypoint != entrypointName {
			t.Errorf("entrypoint_name: want %q, got %q", entrypointName, r.entrypoint)
		}
		if r.by != createdBy {
			t.Errorf("created_by: want %q, got %q", createdBy, r.by)
		}
		if !r.at.Equal(resetAt) {
			t.Errorf("reset_at: want %v, got %v", resetAt, r.at)
		}
	}
	wantIDs := map[string]bool{"S0000000001": true, "S0000000002": true}
	for _, r := range got {
		if !wantIDs[r.id] {
			t.Errorf("unexpected datacenter_node_id %q", r.id)
		}
	}
}

func TestInsertScreentestResets_IdempotentOnRetry(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := "00000000-0000-0000-0000-000000000001"
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)

	scope := PipelineScope{ScriptName: TouchlessPipelineScriptName, EntrypointName: "pipeline_main"}
	nodeIDs := []string{"S0000000001", "S0000000002"}
	resetAt := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	// A Temporal activity retry re-runs the insert with the same pinned reset_at. The second call
	// must not duplicate rows.
	for i := range 2 {
		if err := insertScreentestResets(ctx, pool, "test-workflow", insertScreentestResetsArgs{
			Scope:             scope,
			DatacenterNodeIDs: nodeIDs,
			ResetAt:           resetAt,
		}); err != nil {
			t.Fatalf("insertScreentestResets call %d: %v", i+1, err)
		}
	}

	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM screentest_pipeline_resets WHERE tenant_uuid = $1`, tenantUUID).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != len(nodeIDs) {
		t.Fatalf("reset rows = %d, want %d (retry must not duplicate)", count, len(nodeIDs))
	}

	// A genuinely new reset (different reset_at) still inserts.
	laterReset := resetAt.Add(time.Hour)
	if err := insertScreentestResets(ctx, pool, "test-workflow", insertScreentestResetsArgs{
		Scope:             scope,
		DatacenterNodeIDs: nodeIDs,
		ResetAt:           laterReset,
	}); err != nil {
		t.Fatalf("insertScreentestResets later: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM screentest_pipeline_resets WHERE tenant_uuid = $1`, tenantUUID).Scan(&count); err != nil {
		t.Fatalf("count after later reset: %v", err)
	}
	if count != 2*len(nodeIDs) {
		t.Fatalf("reset rows = %d, want %d (distinct reset_at must insert)", count, 2*len(nodeIDs))
	}
}

func TestInsertScreentestResets_TestTargetPersisted(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")

	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	resetAt := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)

	err := insertScreentestResets(ctx, pool, "tester", insertScreentestResetsArgs{
		Scope:             scope,
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"},
		ResetAt:           resetAt,
		CreatedBy:         "tester",
		TestScriptName:    "example_screen_test.star",
		TestWorkflowName:  "screen_test_multi_rack_screen_test",
	})
	if err != nil {
		t.Fatalf("insert test-scoped reset: %v", err)
	}

	var gotScript, gotWorkflow *string
	row := pool.QueryRow(ctx, `
		SELECT test_script_name, test_workflow_name FROM screentest_pipeline_resets
		WHERE datacenter_node_id = $1 AND reset_at = $2`,
		"test-cluster-topo72001-T01", resetAt)
	if err := row.Scan(&gotScript, &gotWorkflow); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if gotScript == nil || *gotScript != "example_screen_test.star" {
		t.Fatalf("test_script_name = %v, want example_screen_test.star", gotScript)
	}
	if gotWorkflow == nil || *gotWorkflow != "screen_test_multi_rack_screen_test" {
		t.Fatalf("test_workflow_name = %v, want screen_test_multi_rack_screen_test", gotWorkflow)
	}

	// Retry with identical args must be idempotent (ON CONFLICT DO NOTHING).
	if err := insertScreentestResets(ctx, pool, "tester", insertScreentestResetsArgs{
		Scope: scope, DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"}, ResetAt: resetAt,
		CreatedBy: "tester", TestScriptName: "example_screen_test.star", TestWorkflowName: "screen_test_multi_rack_screen_test",
	}); err != nil {
		t.Fatalf("retry insert: %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets WHERE reset_at = $1`, resetAt).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 cutoff row after retry, got %d", count)
	}
}

// a rack-scoped reset records the rack beside the domain on its markers, and a
// domain-scoped one leaves it blank
func TestInsertResetTransitions_RecordsTheRack(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")

	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	rackNode, domainNode := "test-cluster-topo72001-T01", "test-cluster-topo72001-T02"
	resetAt := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	hostnames := map[string]string{rackNode: "test-node-01", domainNode: "test-node-02"}

	if err := InsertResetTransitions(ctx, pool, scope, []string{rackNode}, hostnames, "topo72001", "rack-1", "tester", PhaseFastInRack, resetAt); err != nil {
		t.Fatalf("insert rack reset marker: %v", err)
	}
	if err := InsertResetTransitions(ctx, pool, scope, []string{domainNode}, hostnames, "topo72001", "", "tester", PhaseFastInRack, resetAt); err != nil {
		t.Fatalf("insert domain reset marker: %v", err)
	}
	for node, want := range map[string]string{rackNode: "rack-1", domainNode: ""} {
		var rack *string
		if err := pool.QueryRow(ctx, `
			SELECT rack_name FROM screentest_pipeline_node_transitions
			WHERE datacenter_node_id = $1 AND transition_type = 'RESET'`, node).Scan(&rack); err != nil {
			t.Fatalf("read %s marker: %v", node, err)
		}
		got := ""
		if rack != nil {
			got = *rack
		}
		if got != want {
			t.Errorf("%s marker rack = %q, want %q", node, got, want)
		}
	}
}

// every producer builds reset node IDs from hostnames, so a missing one is a
// producer bug whether or not a tick has registered the scope
func TestInsertResetTransitions_RequiresHostnames(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")

	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	resetAt := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	node := "test-cluster-topo72001-T01"

	for name, hostnames := range map[string]map[string]string{
		"a blank hostname": {node: ""},
		"no hostname":      {},
	} {
		t.Run(name, func(t *testing.T) {
			err := InsertResetTransitions(ctx, pool, scope, []string{node}, hostnames, "topo72001", "", "tester", PhaseMRST, resetAt)
			if err == nil || !strings.Contains(err.Error(), node) || !strings.Contains(err.Error(), "hostnames are required") {
				t.Fatalf("error = %v, want one naming %s and requiring hostnames", err, node)
			}
			// the activity relies on this to fail the reset instead of retrying it
			if !errors.Is(err, ErrResetValidation) {
				t.Fatalf("error should be an ErrResetValidation, got: %v", err)
			}
		})
	}
}

func TestInsertScreentestResets_Empty(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := t.Context()
	if err := insertScreentestResets(ctx, pool, "test", insertScreentestResetsArgs{
		Scope:   PipelineScope{ScriptName: "script.star", EntrypointName: "entrypoint"},
		ResetAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("expected no error for empty list, got %v", err)
	}
}

func TestInsertScreentestResets_RequiresScriptAndEntrypoint(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := t.Context()
	nodes := []string{"S0000000001"}
	now := time.Now().UTC()
	if err := insertScreentestResets(ctx, pool, "test", insertScreentestResetsArgs{
		Scope:             PipelineScope{EntrypointName: "entrypoint"},
		DatacenterNodeIDs: nodes,
		ResetAt:           now,
	}); err == nil {
		t.Error("expected error for empty script_name, got nil")
	}
	if err := insertScreentestResets(ctx, pool, "test", insertScreentestResetsArgs{
		Scope:             PipelineScope{ScriptName: "script.star"},
		DatacenterNodeIDs: nodes,
		ResetAt:           now,
	}); err == nil {
		t.Error("expected error for empty entrypoint_name, got nil")
	}
}

func TestClearNodeStateDeletesOnlyScopedNodes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "clear-state")
	keep, drop := "dcn-keep", "dcn-drop"

	for _, id := range []string{keep, drop} {
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, id, NodeTransitionPhaseStarted, PhaseSNST),
			baseStateArgs(id, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		)
	}

	if err := ClearNodeState(ctx, pool, testPipelineScope(), []string{drop}, time.Now().UTC().Add(time.Hour)); err != nil {
		t.Fatalf("ClearNodeState: %v", err)
	}

	if _, err := GetNodeState(ctx, pool, drop, testPipelineScope()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("GetNodeState(drop) err = %v, want pgx.ErrNoRows", err)
	}
	if _, err := GetNodeState(ctx, pool, keep, testPipelineScope()); err != nil {
		t.Fatalf("GetNodeState(keep): %v", err)
	}
}

func TestInsertResetTransitionsWritesScopedNullRunMarkers(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	nodeIDs := []string{"dcn-reset-1", "dcn-reset-2"}
	hostnames := map[string]string{
		"dcn-reset-1": "gpu-rack-b086-T01",
		"dcn-reset-2": "gpu-rack-b086-T02",
	}
	resetAt := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	if err := InsertResetTransitions(ctx, pool, testPipelineScope(), nodeIDs, hostnames, "gpu-rack-b086", "", "test-actor", PhaseMRST, resetAt); err != nil {
		t.Fatalf("InsertResetTransitions: %v", err)
	}

	// Idempotent: a retry with the same resetAt must not duplicate rows.
	if err := InsertResetTransitions(ctx, pool, testPipelineScope(), nodeIDs, hostnames, "gpu-rack-b086", "", "test-actor", PhaseMRST, resetAt); err != nil {
		t.Fatalf("InsertResetTransitions retry: %v", err)
	}

	transitions, err := GetNodeTransitions(ctx, pool, "dcn-reset-1", testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	if len(transitions) != 1 {
		t.Fatalf("want 1 reset marker, got %d", len(transitions))
	}
	got := transitions[0]
	if got.TransitionType != NodeTransitionReset {
		t.Fatalf("transition_type = %s, want %s", got.TransitionType, NodeTransitionReset)
	}
	if got.Phase != PhaseMRST {
		t.Fatalf("phase = %s, want %s", got.Phase, PhaseMRST)
	}
	if got.PipelineRunID != nil {
		t.Fatalf("pipeline_run_id = %v, want nil", got.PipelineRunID)
	}
	if got.Hostname == nil || *got.Hostname != "gpu-rack-b086-T01" {
		t.Fatalf("hostname = %v, want gpu-rack-b086-T01", got.Hostname)
	}
	if got.DomainName == nil || *got.DomainName != "gpu-rack-b086" {
		t.Fatalf("domain_name = %v, want gpu-rack-b086", got.DomainName)
	}
	if got.CreatedBy == nil || *got.CreatedBy != "test-actor" {
		t.Fatalf("created_by = %v, want %q", got.CreatedBy, "test-actor")
	}
	if !got.CreatedAt.Equal(resetAt) {
		t.Fatalf("created_at = %v, want %v", got.CreatedAt, resetAt)
	}
}

func TestInsertResetTransitionsRegisteredScopeAllowsLegacyNilHostnames(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	nodeID := "dcn-reset-legacy"
	resetAt := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	if err := InsertResetTransitions(ctx, pool, testPipelineScope(), []string{nodeID}, nil, "gpu-rack-b086", "", "test-actor", PhaseNone, resetAt); err != nil {
		t.Fatalf("InsertResetTransitions: %v", err)
	}

	transitions, err := GetNodeTransitions(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	if len(transitions) != 1 {
		t.Fatalf("want 1 reset marker, got %d", len(transitions))
	}
	if transitions[0].TransitionType != NodeTransitionReset {
		t.Fatalf("transition_type = %s, want %s", transitions[0].TransitionType, NodeTransitionReset)
	}
	if transitions[0].Hostname != nil {
		t.Fatalf("hostname = %v, want nil for legacy activity payload", *transitions[0].Hostname)
	}
	if transitions[0].DomainName == nil || *transitions[0].DomainName != "gpu-rack-b086" {
		t.Fatalf("domain_name = %v, want gpu-rack-b086", transitions[0].DomainName)
	}
}

func TestResetPipelineDomainClearsStateWritesMarkerAndCutoff(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "reset-domain")
	nodeID := "dcn-reset-domain"

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseFailed, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusFailed, PhaseSNST),
	)
	// Must postdate the seeded PHASE_FAILED transition (created_at defaults to NOW()) so the
	// RESET marker sorts after it in GetNodeTransitions' created_at-ordered result.
	resetAt := time.Now().UTC().Add(time.Hour)

	if err := ResetPipelineDomain(ctx, pool, "test-actor", ResetPipelineDomainArgs{
		Scope:                   testPipelineScope(),
		DomainName:              "gpu-rack-b086",
		DatacenterNodeIDs:       []string{nodeID},
		DatacenterNodeHostnames: map[string]string{nodeID: "gpu-rack-b086-T01"},
		ResetAt:                 resetAt,
	}); err != nil {
		t.Fatalf("ResetPipelineDomain: %v", err)
	}

	// State cleared.
	if _, err := GetNodeState(ctx, pool, nodeID, testPipelineScope()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("GetNodeState err = %v, want pgx.ErrNoRows", err)
	}

	// Transitions preserved with a RESET marker appended (PHASE_FAILED then RESET).
	transitions, err := GetNodeTransitions(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	if len(transitions) != 2 {
		t.Fatalf("want 2 transitions, got %d", len(transitions))
	}
	if transitions[1].TransitionType != NodeTransitionReset {
		t.Fatalf("last transition = %s, want %s", transitions[1].TransitionType, NodeTransitionReset)
	}
	if transitions[1].Hostname == nil || *transitions[1].Hostname != "gpu-rack-b086-T01" {
		t.Fatalf("reset hostname = %v, want gpu-rack-b086-T01", transitions[1].Hostname)
	}
	if transitions[1].DomainName == nil || *transitions[1].DomainName != "gpu-rack-b086" {
		t.Fatalf("reset domain_name = %v, want gpu-rack-b086", transitions[1].DomainName)
	}

	// Cutoff row written.
	var cutoffCount int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM screentest_pipeline_resets
		WHERE tenant_uuid = $1 AND datacenter_node_id = $2`, tenantUUID, nodeID).Scan(&cutoffCount); err != nil {
		t.Fatalf("count cutoffs: %v", err)
	}
	if cutoffCount != 1 {
		t.Fatalf("cutoff rows = %d, want 1", cutoffCount)
	}
}

// TestResetPipelineDomainRetryPreservesPostResetState covers the retry-safety hole: the first
// reset commits, the orchestrator writes a fresh projection, then Temporal retries the same
// activity with the same ResetAt. Because ClearNodeState is bounded by last_transition_at, the
// duplicate reset must leave the newer state intact and must not duplicate the RESET marker.
func TestResetPipelineDomainRetryPreservesPostResetState(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "reset-retry")
	nodeID := "dcn-reset-retry"

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseFailed, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusFailed, PhaseSNST),
	)
	resetAt := time.Now().UTC().Add(time.Hour)

	resetArgs := ResetPipelineDomainArgs{
		Scope:                   testPipelineScope(),
		DomainName:              "gpu-rack-b086",
		DatacenterNodeIDs:       []string{nodeID},
		DatacenterNodeHostnames: map[string]string{nodeID: "gpu-rack-b086-T01"},
		ResetAt:                 resetAt,
	}
	if err := ResetPipelineDomain(ctx, pool, "test-actor", resetArgs); err != nil {
		t.Fatalf("ResetPipelineDomain (attempt 1): %v", err)
	}
	if _, err := GetNodeState(ctx, pool, nodeID, testPipelineScope()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("GetNodeState after attempt 1 err = %v, want pgx.ErrNoRows", err)
	}

	// Orchestrator re-discovers the node and writes a fresh projection whose last transition
	// postdates the reset cutoff.
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	)
	forceNodeStateTransitionTime(t, ctx, pool, nodeID, resetAt.Add(time.Minute))

	// Temporal retries the identical activity: same ResetAt, so the bounded delete must skip
	// the newer projection and the idempotent inserts must not duplicate.
	if err := ResetPipelineDomain(ctx, pool, "test-actor", resetArgs); err != nil {
		t.Fatalf("ResetPipelineDomain (attempt 2): %v", err)
	}

	if got := countNodeStates(t, ctx, pool, nodeID); got != 1 {
		t.Fatalf("node_state rows after retry = %d, want 1 (fresh state must survive)", got)
	}
	if _, err := GetNodeState(ctx, pool, nodeID, testPipelineScope()); err != nil {
		t.Fatalf("GetNodeState after retry: %v", err)
	}

	// Exactly one RESET marker despite two reset attempts.
	transitions, err := GetNodeTransitions(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	var resetMarkers int
	for _, tr := range transitions {
		if tr.TransitionType == NodeTransitionReset {
			resetMarkers++
		}
	}
	if resetMarkers != 1 {
		t.Fatalf("RESET markers = %d, want 1", resetMarkers)
	}
}

func TestAppendPipelineEligibleNodesFilterAndRead(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	first, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18]",
		Reason:       "initial rack",
	})
	if err != nil {
		t.Fatalf("AppendPipelineEligibleNodesFilter first: %v", err)
	}
	if first.PreviousNodeIDFilter != "" {
		t.Fatalf("previous filter = %q, want empty", first.PreviousNodeIDFilter)
	}
	if first.CurrentNodeIDFilter != "gpu-rack-b114-T[01-18]" {
		t.Fatalf("current filter = %q", first.CurrentNodeIDFilter)
	}
	if first.CreatedBy != "user@fixture.example.com" {
		t.Fatalf("created_by = %q", first.CreatedBy)
	}

	second, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b121-T[01-17]",
		Reason:       "append rack",
	})
	if err != nil {
		t.Fatalf("AppendPipelineEligibleNodesFilter second: %v", err)
	}
	wantCombined := "gpu-rack-b114-T[01-18],gpu-rack-b121-T[01-17]"
	if second.PreviousNodeIDFilter != "gpu-rack-b114-T[01-18]" || second.CurrentNodeIDFilter != wantCombined {
		t.Fatalf("append filters = previous %q current %q, want previous %q current %q", second.PreviousNodeIDFilter, second.CurrentNodeIDFilter, "gpu-rack-b114-T[01-18]", wantCombined)
	}

	got, err := GetPipelineEligibleNodesFilter(ctx, pool, GetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("GetPipelineEligibleNodesFilter: %v", err)
	}
	if got.NodeIDFilter != wantCombined {
		t.Fatalf("got filter %+v, want node_id_filter=%q", got, wantCombined)
	}

	replaced, err := SetPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", SetPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b130-T[01-17]",
		Reason:       "replace rack set",
	})
	if err != nil {
		t.Fatalf("SetPipelineEligibleNodesFilter: %v", err)
	}
	if replaced.PreviousNodeIDFilter != wantCombined || replaced.CurrentNodeIDFilter != "gpu-rack-b130-T[01-17]" {
		t.Fatalf("set filters = previous %q current %q, want previous %q current gpu-rack-b130-T[01-17]", replaced.PreviousNodeIDFilter, replaced.CurrentNodeIDFilter, wantCombined)
	}

	got, err = GetPipelineEligibleNodesFilter(ctx, pool, GetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("GetPipelineEligibleNodesFilter after set: %v", err)
	}
	if got.NodeIDFilter != "gpu-rack-b130-T[01-17]" {
		t.Fatalf("got filter after set %+v, want node_id_filter=gpu-rack-b130-T[01-17]", got)
	}
}

func TestAppendPipelineEligibleNodesFilterIsIdempotent(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	first, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18]",
	})
	if err != nil {
		t.Fatalf("AppendPipelineEligibleNodesFilter first: %v", err)
	}

	retry, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18]",
	})
	if err != nil {
		t.Fatalf("AppendPipelineEligibleNodesFilter retry: %v", err)
	}
	if retry.CurrentNodeIDFilter != first.CurrentNodeIDFilter {
		t.Fatalf("retry current filter = %q, want %q", retry.CurrentNodeIDFilter, first.CurrentNodeIDFilter)
	}
	if !retry.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("retry created_at = %s, want original %s", retry.CreatedAt, first.CreatedAt)
	}

	var rowCount int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM screentest_pipeline_eligible_node_filters
		WHERE script_name = @script_name AND entrypoint_name = @entrypoint_name
	`, pgx.NamedArgs{
		"script_name":     testPipelineScope().ScriptName,
		"entrypoint_name": testPipelineScope().EntrypointName,
	}).Scan(&rowCount); err != nil {
		t.Fatalf("count eligible-node filter rows: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("row count = %d, want 1", rowCount)
	}
}

func TestSetPipelineEligibleNodesFilterControlValues(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "empty clears to no match",
			in:   "",
			want: PipelineEligibleNodesFilterNoMatch,
		},
		{
			name: "whitespace clears to no match",
			in:   "   ",
			want: PipelineEligibleNodesFilterNoMatch,
		},
		{
			name: "star stores all observed",
			in:   PipelineEligibleNodesFilterAllObserved,
			want: PipelineEligibleNodesFilterAllObserved,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := ctxWithTenant(t, uuid.New())
			registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())
			result, err := SetPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", SetPipelineEligibleNodesFilterArgs{
				Scope:        testPipelineScope(),
				NodeIDFilter: tt.in,
			})
			if err != nil {
				t.Fatalf("SetPipelineEligibleNodesFilter: %v", err)
			}
			if result.CurrentNodeIDFilter != tt.want {
				t.Fatalf("current filter = %q, want %q", result.CurrentNodeIDFilter, tt.want)
			}

			got, err := GetPipelineEligibleNodesFilter(ctx, pool, GetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()})
			if err != nil {
				t.Fatalf("GetPipelineEligibleNodesFilter: %v", err)
			}
			if got.NodeIDFilter != tt.want {
				t.Fatalf("persisted filter = %q, want %q", got.NodeIDFilter, tt.want)
			}
		})
	}
}

func TestAppendPipelineEligibleNodesFilterAfterControlValues(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	if _, err := SetPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", SetPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "",
	}); err != nil {
		t.Fatalf("clear filter: %v", err)
	}
	appendedAfterClear, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18]",
	})
	if err != nil {
		t.Fatalf("append after clear: %v", err)
	}
	if appendedAfterClear.PreviousNodeIDFilter != PipelineEligibleNodesFilterNoMatch || appendedAfterClear.CurrentNodeIDFilter != "gpu-rack-b114-T[01-18]" {
		t.Fatalf("append after clear previous/current = %q/%q", appendedAfterClear.PreviousNodeIDFilter, appendedAfterClear.CurrentNodeIDFilter)
	}

	all, err := SetPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", SetPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: PipelineEligibleNodesFilterAllObserved,
	})
	if err != nil {
		t.Fatalf("set all observed: %v", err)
	}
	appendedAfterAll, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b121-T[01-17]",
	})
	if err != nil {
		t.Fatalf("append after all observed: %v", err)
	}
	if appendedAfterAll.CurrentNodeIDFilter != PipelineEligibleNodesFilterAllObserved {
		t.Fatalf("append after all observed current = %q, want %q", appendedAfterAll.CurrentNodeIDFilter, PipelineEligibleNodesFilterAllObserved)
	}
	if !appendedAfterAll.CreatedAt.Equal(all.CreatedAt) {
		t.Fatalf("append after all observed inserted new row, got created_at %s want %s", appendedAfterAll.CreatedAt, all.CreatedAt)
	}
}

func TestGetPipelineEligibleNodesFilterUsesLatestSerialID(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	scope := testPipelineScope()

	if _, err := pool.Exec(ctx, `
		INSERT INTO screentest_pipeline_eligible_node_filters (
			tenant_uuid, script_name, entrypoint_name, node_id_filter, created_by, created_at
		)
		VALUES
			(@tenant_uuid, @script_name, @entrypoint_name, 'gpu-rack-b001-T[01-18]', 'a@fixture.example.com', now()),
			(@tenant_uuid, @script_name, @entrypoint_name, 'gpu-rack-b002-T[01-18]', 'b@fixture.example.com', now() - interval '1 hour')
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
	}); err != nil {
		t.Fatalf("insert eligible-node filters: %v", err)
	}

	got, err := GetPipelineEligibleNodesFilter(ctx, pool, GetPipelineEligibleNodesFilterArgs{Scope: scope})
	if err != nil {
		t.Fatalf("GetPipelineEligibleNodesFilter: %v", err)
	}
	if got.NodeIDFilter != "gpu-rack-b002-T[01-18]" {
		t.Fatalf("latest filter = %+v, want node_id_filter=gpu-rack-b002-T[01-18]", got)
	}
}

func TestGetPipelineEligibleNodesFilterNoRow(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())

	got, err := GetPipelineEligibleNodesFilter(ctx, pool, GetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("GetPipelineEligibleNodesFilter no row: %v", err)
	}
	if got.NodeIDFilter != "" {
		t.Fatalf("no row = %+v, want empty filter", got)
	}
}

func TestAppendPipelineEligibleNodesFilterTenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)
	registerTestPipeline(t, ctxA, pool, testPipelineScope(), testLivePhases())
	registerTestPipeline(t, ctxB, pool, testPipelineScope(), testLivePhases())

	if _, err := AppendPipelineEligibleNodesFilter(ctxA, pool, "a@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b005-T[01-18]",
	}); err != nil {
		t.Fatalf("tenant A update: %v", err)
	}
	if _, err := AppendPipelineEligibleNodesFilter(ctxB, pool, "b@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18]",
	}); err != nil {
		t.Fatalf("tenant B update: %v", err)
	}

	gotA, err := GetPipelineEligibleNodesFilter(ctxA, pool, GetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("tenant A get: %v", err)
	}
	gotB, err := GetPipelineEligibleNodesFilter(ctxB, pool, GetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("tenant B get: %v", err)
	}
	if gotA.NodeIDFilter != "gpu-rack-b005-T[01-18]" {
		t.Fatalf("tenant A filter = %q", gotA.NodeIDFilter)
	}
	if gotB.NodeIDFilter != "gpu-rack-b114-T[01-18]" {
		t.Fatalf("tenant B filter = %q", gotB.NodeIDFilter)
	}
}

func TestAppendPipelineEligibleNodesFilterValidation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())

	tests := []struct {
		name      string
		args      AppendPipelineEligibleNodesFilterArgs
		createdBy string
	}{
		{
			name:      "empty selection",
			args:      AppendPipelineEligibleNodesFilterArgs{Scope: testPipelineScope()},
			createdBy: "user@fixture.example.com",
		},
		{
			name:      "all observed control value",
			args:      AppendPipelineEligibleNodesFilterArgs{Scope: testPipelineScope(), NodeIDFilter: PipelineEligibleNodesFilterAllObserved},
			createdBy: "user@fixture.example.com",
		},
		{
			name:      "no match control value",
			args:      AppendPipelineEligibleNodesFilterArgs{Scope: testPipelineScope(), NodeIDFilter: PipelineEligibleNodesFilterNoMatch},
			createdBy: "user@fixture.example.com",
		},
		{
			name:      "invalid slurm syntax",
			args:      AppendPipelineEligibleNodesFilterArgs{Scope: testPipelineScope(), NodeIDFilter: "gpu-rack-b005-T[01-18"},
			createdBy: "user@fixture.example.com",
		},
		{
			name:      "missing created_by",
			args:      AppendPipelineEligibleNodesFilterArgs{Scope: testPipelineScope(), NodeIDFilter: "gpu-rack-b005-T[01-18]"},
			createdBy: "",
		},
		{
			name: "unregistered pipeline scope",
			args: AppendPipelineEligibleNodesFilterArgs{
				Scope:        PipelineScope{ScriptName: "other_pipeline.star", EntrypointName: "pipeline_main_live"},
				NodeIDFilter: "gpu-rack-b005-T[01-18]",
			},
			createdBy: "user@fixture.example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := AppendPipelineEligibleNodesFilter(ctx, pool, tt.createdBy, tt.args); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestSetPipelineEligibleNodesFilterValidation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())

	tests := []struct {
		name      string
		args      SetPipelineEligibleNodesFilterArgs
		createdBy string
	}{
		{
			name:      "invalid slurm syntax",
			args:      SetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope(), NodeIDFilter: "gpu-rack-b005-T[01-18"},
			createdBy: "user@fixture.example.com",
		},
		{
			name:      "missing created_by",
			args:      SetPipelineEligibleNodesFilterArgs{Scope: testPipelineScope(), NodeIDFilter: "gpu-rack-b005-T[01-18]"},
			createdBy: "",
		},
		{
			name: "unregistered pipeline scope",
			args: SetPipelineEligibleNodesFilterArgs{
				Scope:        PipelineScope{ScriptName: "other_pipeline.star", EntrypointName: "pipeline_main_live"},
				NodeIDFilter: "gpu-rack-b005-T[01-18]",
			},
			createdBy: "user@fixture.example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := SetPipelineEligibleNodesFilter(ctx, pool, tt.createdBy, tt.args); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestAppendPipelineEligibleNodesFilterWarnsWhenPipelineRunning(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())
	run := createPipelineRun(t, ctx, pool, tenantUUID, "running-filter")
	if _, err := pool.Exec(ctx, `
		UPDATE script_workflow_runs
		SET status = 'RUNNING'
		WHERE id = @script_workflow_run_id
	`, pgx.NamedArgs{"script_workflow_run_id": run.ScriptWorkflowRunID}); err != nil {
		t.Fatalf("mark workflow running: %v", err)
	}

	result, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{
		Scope:        testPipelineScope(),
		NodeIDFilter: "gpu-rack-b005-T[01-18]",
	})
	if err != nil {
		t.Fatalf("AppendPipelineEligibleNodesFilter: %v", err)
	}
	if len(result.Warnings) != 1 || !strings.Contains(result.Warnings[0], "currently running") {
		t.Fatalf("warnings = %v, want running warning", result.Warnings)
	}
}

func TestPipelineDomainThresholdOverrideLifecycle(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())
	createdAt := time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC)

	created, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b086",
		Phases:         []PhaseType{PhaseMNST, PhaseMRST},
		MinNodes:       15,
		OverrideReason: "known bad nodes excluded",
		CreatedAt:      createdAt,
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride: %v", err)
	}
	if len(created.Overrides) != 2 {
		t.Fatalf("created overrides = %d, want 2", len(created.Overrides))
	}
	for _, override := range created.Overrides {
		if override.DomainName != "gpu-rack-b086" {
			t.Fatalf("domain_name = %q, want gpu-rack-b086", override.DomainName)
		}
		if override.MinNodes != 15 {
			t.Fatalf("min_nodes = %d, want 15", override.MinNodes)
		}
		if override.OverrideReason != "known bad nodes excluded" {
			t.Fatalf("override_reason = %q", override.OverrideReason)
		}
		if override.CreatedBy != "user@fixture.example.com" {
			t.Fatalf("created_by = %q", override.CreatedBy)
		}
		if !override.CreatedAt.Equal(createdAt) {
			t.Fatalf("created_at = %s, want %s", override.CreatedAt, createdAt)
		}
		if override.UsedAt != nil || override.InvalidatedAt != nil {
			t.Fatalf("new override is terminal: used_at=%v invalidated_at=%v", override.UsedAt, override.InvalidatedAt)
		}
	}

	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{
		Scope: testPipelineScope(),
	})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides: %v", err)
	}
	if len(active.Overrides) != 2 {
		t.Fatalf("active overrides = %d, want 2", len(active.Overrides))
	}

	mnstID := int64(0)
	mrstID := int64(0)
	for _, override := range active.Overrides {
		switch override.Phase {
		case PhaseMNST:
			mnstID = override.ID
		case PhaseMRST:
			mrstID = override.ID
		}
	}
	if mnstID == 0 || mrstID == 0 {
		t.Fatalf("missing phase IDs in active overrides: %+v", active.Overrides)
	}

	usedAt := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	used, err := MarkPipelineDomainThresholdOverridesUsed(ctx, pool, MarkPipelineDomainThresholdOverridesUsedArgs{
		Scope:       testPipelineScope(),
		OverrideIDs: []int64{mnstID},
		UsedAt:      usedAt,
	})
	if err != nil {
		t.Fatalf("MarkPipelineDomainThresholdOverridesUsed: %v", err)
	}
	if len(used.Overrides) != 1 || used.Overrides[0].UsedAt == nil || !used.Overrides[0].UsedAt.Equal(usedAt) {
		t.Fatalf("used overrides = %+v, want one override at %s", used.Overrides, usedAt)
	}

	active, err = GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{
		Scope: testPipelineScope(),
	})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides after used: %v", err)
	}
	if len(active.Overrides) != 1 || active.Overrides[0].ID != mrstID {
		t.Fatalf("active after used = %+v, want only MRST id %d", active.Overrides, mrstID)
	}

	invalidatedAt := usedAt.Add(time.Hour)
	invalidated, err := InvalidatePipelineDomainThresholdOverrides(ctx, pool, InvalidatePipelineDomainThresholdOverridesArgs{
		Scope:             testPipelineScope(),
		OverrideIDs:       []int64{mrstID},
		InvalidatedAt:     invalidatedAt,
		InvalidatedReason: "operator canceled approval",
	})
	if err != nil {
		t.Fatalf("InvalidatePipelineDomainThresholdOverrides: %v", err)
	}
	if len(invalidated.Overrides) != 1 || invalidated.Overrides[0].InvalidatedAt == nil || !invalidated.Overrides[0].InvalidatedAt.Equal(invalidatedAt) {
		t.Fatalf("invalidated overrides = %+v, want one override at %s", invalidated.Overrides, invalidatedAt)
	}
	if invalidated.Overrides[0].InvalidatedReason != "operator canceled approval" {
		t.Fatalf("invalidated reason = %q", invalidated.Overrides[0].InvalidatedReason)
	}

	missing, err := GetPipelineDomainThresholdOverride(ctx, pool, GetPipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		OverrideID: mrstID + 1000,
	})
	if err != nil {
		t.Fatalf("GetPipelineDomainThresholdOverride missing: %v", err)
	}
	if missing != nil {
		t.Fatalf("missing override = %+v, want nil", missing)
	}

	active, err = GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{
		Scope: testPipelineScope(),
	})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides after invalidated: %v", err)
	}
	if len(active.Overrides) != 0 {
		t.Fatalf("active after invalidated = %+v, want none", active.Overrides)
	}

	latest, err := GetLatestPipelineDomainThresholdOverridesForDomain(ctx, pool, GetLatestPipelineDomainThresholdOverridesForDomainArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
	})
	if err != nil {
		t.Fatalf("GetLatestPipelineDomainThresholdOverridesForDomain: %v", err)
	}
	if len(latest.Overrides) != 2 {
		t.Fatalf("latest overrides = %+v, want used MNST and invalidated MRST", latest.Overrides)
	}
	latestByPhase := make(map[PhaseType]PipelineDomainThresholdOverride, len(latest.Overrides))
	for _, override := range latest.Overrides {
		latestByPhase[override.Phase] = override
	}
	if got := latestByPhase[PhaseMNST]; got.ID != mnstID || got.UsedAt == nil {
		t.Fatalf("latest MNST override = %+v, want used row %d", got, mnstID)
	}
	if got := latestByPhase[PhaseMRST]; got.ID != mrstID || got.InvalidatedAt == nil {
		t.Fatalf("latest MRST override = %+v, want invalidated row %d", got, mrstID)
	}
}

func TestCreatePipelineDomainThresholdOverrideSupersedesSameDomainPhase(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())
	createdAt := time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC)

	first, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []PhaseType{PhaseMRST, PhaseWLST},
		MinNodes:   15,
		CreatedAt:  createdAt,
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride first: %v", err)
	}

	second, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []PhaseType{PhaseMRST},
		MinNodes:   14,
		CreatedAt:  createdAt.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride second: %v", err)
	}
	if len(second.Overrides) != 1 || second.Overrides[0].MinNodes != 14 {
		t.Fatalf("second overrides = %+v, want one min_nodes=14", second.Overrides)
	}

	firstMRSTID := int64(0)
	firstWLSTID := int64(0)
	for _, override := range first.Overrides {
		switch override.Phase {
		case PhaseMRST:
			firstMRSTID = override.ID
		case PhaseWLST:
			firstWLSTID = override.ID
		}
	}
	if firstMRSTID == 0 || firstWLSTID == 0 {
		t.Fatalf("first create did not return MRST and WLST overrides: %+v", first.Overrides)
	}

	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides: %v", err)
	}
	if len(active.Overrides) != 2 {
		t.Fatalf("active overrides = %+v, want MRST replacement plus original WLST", active.Overrides)
	}
	activeByPhase := map[PhaseType]PipelineDomainThresholdOverride{}
	for _, override := range active.Overrides {
		activeByPhase[override.Phase] = override
	}
	if activeByPhase[PhaseMRST].ID != second.Overrides[0].ID || activeByPhase[PhaseMRST].MinNodes != 14 {
		t.Fatalf("active MRST = %+v, want replacement %+v", activeByPhase[PhaseMRST], second.Overrides[0])
	}
	if activeByPhase[PhaseWLST].ID != firstWLSTID {
		t.Fatalf("active WLST = %+v, want original WLST from first create", activeByPhase[PhaseWLST])
	}

	var invalidatedAt *time.Time
	var invalidatedReason string
	err = pool.QueryRow(ctx, `
		SELECT invalidated_at, invalidated_reason
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE id = @id
	`, pgx.NamedArgs{"id": firstMRSTID}).Scan(&invalidatedAt, &invalidatedReason)
	if err != nil {
		t.Fatalf("query old MRST override: %v", err)
	}
	if invalidatedAt == nil || invalidatedReason != "superseded by newer override" {
		t.Fatalf("old MRST invalidation = at %v reason %q", invalidatedAt, invalidatedReason)
	}

	_, err = CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b999",
		Phases:     []PhaseType{PhaseMRST},
		MinNodes:   13,
		CreatedAt:  createdAt.Add(2 * time.Minute),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride other domain: %v", err)
	}
	// A terminal row can be updated after its replacement is created; lifecycle
	// recency must not make that older generation win the latest-per-phase query.
	var terminalUpdatedAt time.Time
	err = pool.QueryRow(ctx, `
		UPDATE screentest_pipeline_domain_threshold_overrides
		SET invalidated_reason = invalidated_reason
		WHERE tenant_uuid = @tenant_uuid AND id = @id
		RETURNING updated_at
	`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"id":          firstMRSTID,
	}).Scan(&terminalUpdatedAt)
	if err != nil {
		t.Fatalf("touch old MRST override: %v", err)
	}
	if !terminalUpdatedAt.After(second.Overrides[0].UpdatedAt) {
		t.Fatalf("terminal updated_at = %s, want after active updated_at %s", terminalUpdatedAt, second.Overrides[0].UpdatedAt)
	}
	latest, err := GetLatestPipelineDomainThresholdOverridesForDomain(ctx, pool, GetLatestPipelineDomainThresholdOverridesForDomainArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
	})
	if err != nil {
		t.Fatalf("GetLatestPipelineDomainThresholdOverridesForDomain: %v", err)
	}
	if len(latest.Overrides) != 2 {
		t.Fatalf("latest overrides = %+v, want one MRST and WLST row", latest.Overrides)
	}
	latestByPhase := make(map[PhaseType]PipelineDomainThresholdOverride, len(latest.Overrides))
	for _, override := range latest.Overrides {
		if override.DomainName != "gpu-rack-b086" {
			t.Fatalf("domain override leaked %q", override.DomainName)
		}
		latestByPhase[override.Phase] = override
	}
	if latestByPhase[PhaseMRST].ID != second.Overrides[0].ID || latestByPhase[PhaseWLST].ID != firstWLSTID {
		t.Fatalf("latest overrides by phase = %+v", latestByPhase)
	}
}

func TestPipelineDomainThresholdOverrideValidation(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	// registered, so each phase case reaches its own check rather than the
	// unregistered-scope refusal
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())
	createdAt := time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		run  func() error
		want string
	}{
		{
			name: "missing created by",
			want: "created_by is required",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), DomainName: "gpu-rack-b086", Phases: []PhaseType{PhaseMRST}, MinNodes: 15, CreatedAt: createdAt})
				return err
			},
		},
		{
			name: "missing domain",
			want: "domain_name is required",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), Phases: []PhaseType{PhaseMRST}, MinNodes: 15, CreatedAt: createdAt})
				return err
			},
		},
		{
			name: "missing phases",
			want: "phases are required",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), DomainName: "gpu-rack-b086", MinNodes: 15, CreatedAt: createdAt})
				return err
			},
		},
		{
			name: "none is not a launch phase",
			want: "phase \"NONE\" is not a launch phase",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), DomainName: "gpu-rack-b086", Phases: []PhaseType{PhaseNone}, MinNodes: 15, CreatedAt: createdAt})
				return err
			},
		},
		{
			name: "duplicate phase",
			want: "phase \"MRST\" is duplicated",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), DomainName: "gpu-rack-b086", Phases: []PhaseType{PhaseMRST, PhaseMRST}, MinNodes: 15, CreatedAt: createdAt})
				return err
			},
		},
		{
			name: "invalid minimum",
			want: "min_nodes must be greater than 0",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), DomainName: "gpu-rack-b086", Phases: []PhaseType{PhaseMRST}, CreatedAt: createdAt})
				return err
			},
		},
		{
			name: "missing created at",
			want: "created_at is required",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{Scope: testPipelineScope(), DomainName: "gpu-rack-b086", Phases: []PhaseType{PhaseMRST}, MinNodes: 15})
				return err
			},
		},
		{
			name: "unregistered scope",
			want: "unregistered pipeline scope other_pipeline.star/pipeline_main_live",
			run: func() error {
				_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
					Scope:      PipelineScope{ScriptName: "other_pipeline.star", EntrypointName: "pipeline_main_live"},
					DomainName: "gpu-rack-b086",
					Phases:     []PhaseType{PhaseMRST},
					MinNodes:   15,
					CreatedAt:  createdAt,
				})
				return err
			},
		},
		{
			name: "mark used missing used at",
			want: "used_at is required",
			run: func() error {
				_, err := MarkPipelineDomainThresholdOverridesUsed(ctx, pool, MarkPipelineDomainThresholdOverridesUsedArgs{
					Scope:       testPipelineScope(),
					OverrideIDs: []int64{1},
				})
				return err
			},
		},
		{
			name: "invalidate missing invalidated at",
			want: "invalidated_at is required",
			run: func() error {
				_, err := InvalidatePipelineDomainThresholdOverrides(ctx, pool, InvalidatePipelineDomainThresholdOverridesArgs{
					Scope:       testPipelineScope(),
					OverrideIDs: []int64{1},
				})
				return err
			},
		},
		{
			name: "invalidate domains missing invalidated at",
			want: "invalidated_at is required",
			run: func() error {
				_, err := InvalidateActivePipelineDomainThresholdOverridesForDomains(ctx, pool, InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs{
					Scope:       testPipelineScope(),
					DomainNames: []string{"gpu-rack-b086"},
				})
				return err
			},
		},
		{
			name: "latest domain overrides missing domain",
			want: "domain_name is required",
			run: func() error {
				_, err := GetLatestPipelineDomainThresholdOverridesForDomain(ctx, pool, GetLatestPipelineDomainThresholdOverridesForDomainArgs{
					Scope: testPipelineScope(),
				})
				return err
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.run()
			if !IsPipelineDomainThresholdOverrideValidationError(err) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want a validation error containing %q", err, tt.want)
			}
		})
	}
}

func TestPipelineDomainThresholdOverrideTenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)
	registerTestPipeline(t, ctxA, pool, testPipelineScope(), testLivePhases())
	registerTestPipeline(t, ctxB, pool, testPipelineScope(), testLivePhases())
	createdAt := time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC)

	if _, err := CreatePipelineDomainThresholdOverride(ctxA, pool, "a@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []PhaseType{PhaseMRST},
		MinNodes:   15,
		CreatedAt:  createdAt,
	}); err != nil {
		t.Fatalf("tenant A create: %v", err)
	}
	if _, err := CreatePipelineDomainThresholdOverride(ctxB, pool, "b@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b121",
		Phases:     []PhaseType{PhaseMRST},
		MinNodes:   14,
		CreatedAt:  createdAt,
	}); err != nil {
		t.Fatalf("tenant B create: %v", err)
	}

	gotA, err := GetActivePipelineDomainThresholdOverrides(ctxA, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("tenant A get: %v", err)
	}
	gotB, err := GetActivePipelineDomainThresholdOverrides(ctxB, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("tenant B get: %v", err)
	}
	if len(gotA.Overrides) != 1 || gotA.Overrides[0].DomainName != "gpu-rack-b086" {
		t.Fatalf("tenant A overrides = %+v", gotA.Overrides)
	}
	if len(gotB.Overrides) != 1 || gotB.Overrides[0].DomainName != "gpu-rack-b121" {
		t.Fatalf("tenant B overrides = %+v", gotB.Overrides)
	}
}

func TestResetPipelineDomainRegisteredScopeRequiresDomainName(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	err := ResetPipelineDomain(ctx, pool, "user@fixture.example.com", ResetPipelineDomainArgs{
		Scope:             testPipelineScope(),
		DatacenterNodeIDs: []string{"dcn-reset-override"},
		ResetAt:           time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
	})
	if err == nil || !strings.Contains(err.Error(), "domain_name is required") {
		t.Fatalf("ResetPipelineDomain error = %v, want domain_name required", err)
	}
	if !errors.Is(err, ErrResetValidation) {
		t.Fatalf("error should be an ErrResetValidation, got: %v", err)
	}
}

func TestResetPipelineDomainInvalidatesDomainThresholdOverrides(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())
	createdAt := time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC)

	if _, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []PhaseType{PhaseMRST},
		MinNodes:   15,
		CreatedAt:  createdAt,
	}); err != nil {
		t.Fatalf("create gpu-rack-b086 override: %v", err)
	}
	if _, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b121",
		Phases:     []PhaseType{PhaseMRST},
		MinNodes:   15,
		CreatedAt:  createdAt,
	}); err != nil {
		t.Fatalf("create gpu-rack-b121 override: %v", err)
	}

	resetAt := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	if err := ResetPipelineDomain(ctx, pool, "user@fixture.example.com", ResetPipelineDomainArgs{
		Scope:                   testPipelineScope(),
		DomainName:              "gpu-rack-b086",
		DatacenterNodeIDs:       []string{"dcn-reset-override"},
		DatacenterNodeHostnames: map[string]string{"dcn-reset-override": "gpu-rack-b086-T01"},
		ResetAt:                 resetAt,
	}); err != nil {
		t.Fatalf("ResetPipelineDomain: %v", err)
	}

	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides: %v", err)
	}
	if len(active.Overrides) != 1 || active.Overrides[0].DomainName != "gpu-rack-b121" {
		t.Fatalf("active overrides after reset = %+v, want only gpu-rack-b121", active.Overrides)
	}

	var invalidatedAt *time.Time
	var invalidatedReason string
	if err := pool.QueryRow(ctx, `
		SELECT invalidated_at, invalidated_reason
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE domain_name = 'gpu-rack-b086'
	`).Scan(&invalidatedAt, &invalidatedReason); err != nil {
		t.Fatalf("query reset override: %v", err)
	}
	if invalidatedAt == nil || !invalidatedAt.Equal(resetAt) || invalidatedReason != "domain reset" {
		t.Fatalf("reset invalidation = at %v reason %q, want at %s reason domain reset", invalidatedAt, invalidatedReason, resetAt)
	}
}

// rows filed before the registry outlive it for a scope that has not ticked
// since, so a reset still closes them rather than leave them approving a fresh
// run
func TestResetPipelineDomainInvalidatesUnregisteredScopeOverrides(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	scope := testPipelineScope()
	if _, err := pool.Exec(ctx, `
		INSERT INTO screentest_pipeline_domain_threshold_overrides (
			tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at
		) VALUES (@tenant_uuid, @script_name, @entrypoint_name, 'gpu-rack-b086', 'MRST', 'domain', 15, '', 'user@fixture.example.com', @created_at)`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_name":     scope.ScriptName,
			"entrypoint_name": scope.EntrypointName,
			"created_at":      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
		}); err != nil {
		t.Fatalf("insert pre-registry override: %v", err)
	}

	resetAt := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	if err := ResetPipelineDomain(ctx, pool, "user@fixture.example.com", ResetPipelineDomainArgs{
		Scope:                   scope,
		DomainName:              "gpu-rack-b086",
		DatacenterNodeIDs:       []string{"dcn-reset-override"},
		DatacenterNodeHostnames: map[string]string{"dcn-reset-override": "gpu-rack-b086-T01"},
		ResetAt:                 resetAt,
	}); err != nil {
		t.Fatalf("ResetPipelineDomain: %v", err)
	}

	var invalidatedAt *time.Time
	var invalidatedReason string
	if err := pool.QueryRow(ctx, `
		SELECT invalidated_at, invalidated_reason
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE tenant_uuid = @tenant_uuid AND domain_name = 'gpu-rack-b086'
	`, pgx.NamedArgs{"tenant_uuid": tenantUUID}).Scan(&invalidatedAt, &invalidatedReason); err != nil {
		t.Fatalf("query reset override: %v", err)
	}
	if invalidatedAt == nil || !invalidatedAt.Equal(resetAt) || invalidatedReason != "domain reset" {
		t.Fatalf("reset invalidation = at %v reason %q, want at %s reason domain reset", invalidatedAt, invalidatedReason, resetAt)
	}
}

func TestGetOrCreatePipelineRunRejectsCrossTenantWhenRowExists(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)

	scriptWorkflowRunID := insertScriptWorkflowRun(t, ctxA, pool, tenantA, "tenant-mismatch")

	run, err := GetOrCreatePipelineRun(ctxA, pool, GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: scriptWorkflowRunID,
		Scope:               testPipelineScope(),
	})
	if err != nil {
		t.Fatalf("GetOrCreatePipelineRun tenant A: %v", err)
	}
	if run.TenantUUID != tenantA {
		t.Fatalf("pipeline run tenant = %s, want %s", run.TenantUUID, tenantA)
	}

	_, err = GetOrCreatePipelineRun(ctxB, pool, GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: scriptWorkflowRunID,
		Scope:               testPipelineScope(),
	})
	if err == nil {
		t.Fatal("GetOrCreatePipelineRun tenant B succeeded, want tenant mismatch error")
	}
	// Tenant B's INSERT...SELECT filters at SELECT time (swr.tenant_uuid = B fails) so we
	// hit the "not found for tenant" path rather than the post-read tenant guard. The
	// existing tenant A row is left untouched.
	if !strings.Contains(err.Error(), "not found for tenant") {
		t.Fatalf("GetOrCreatePipelineRun tenant B error = %v, want \"not found for tenant\"", err)
	}
	if got := countPipelineRuns(t, ctxA, pool, scriptWorkflowRunID); got != 1 {
		t.Fatalf("screentest_pipeline_runs count = %d, want 1 (only tenant A's row)", got)
	}
}

func TestGetOrCreatePipelineRunRejectsCrossTenantOnFirstCreate(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)

	scriptWorkflowRunID := insertScriptWorkflowRun(t, ctxA, pool, tenantA, "first-create-cross-tenant")

	// No prior GetOrCreatePipelineRun for tenant A — go straight to tenant B with an SWR
	// that belongs to A. Pre-fix this would have created a poisoned row anchored under B
	// because the FK only checks script_workflow_runs(id), not (id, tenant_uuid).
	_, err := GetOrCreatePipelineRun(ctxB, pool, GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: scriptWorkflowRunID,
		Scope:               testPipelineScope(),
	})
	if err == nil {
		t.Fatal("GetOrCreatePipelineRun tenant B on fresh SWR succeeded, want cross-tenant error")
	}
	if !strings.Contains(err.Error(), "not found for tenant") {
		t.Fatalf("GetOrCreatePipelineRun tenant B error = %v, want \"not found for tenant\"", err)
	}
	if got := countPipelineRuns(t, ctxA, pool, scriptWorkflowRunID); got != 0 {
		t.Fatalf("screentest_pipeline_runs count = %d, want 0 (no row should have been created)", got)
	}
}

func TestGetNodeLastTransitions(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "last-transitions")

	// dcn-latest progresses through two transitions. Distinct values make this
	// assert that every transition field comes from the row the projection now
	// references, rather than from its earlier history.
	firstReason := "initial transition reason"
	firstTransitionArgs := baseTransitionArgs(run.ID, "dcn-latest", NodeTransitionPhaseStarted, PhaseSNST)
	firstTransitionArgs.ReasonCode = ReasonCodeNodeLocked
	firstTransitionArgs.Reason = &firstReason
	applyTransitionForTest(t, ctx, pool,
		firstTransitionArgs,
		baseStateArgs("dcn-latest", PhaseSNST, PhaseStatusInProgress, PhaseSNST))

	latestReason := "latest transition reason"
	latestTransitionArgs := baseTransitionArgs(run.ID, "dcn-latest", NodeTransitionPhaseFailed, PhaseMRST)
	latestTransitionArgs.ReasonCode = ReasonCodeFailureCapExceeded
	latestTransitionArgs.Reason = &latestReason
	latestTransition, _, err := ApplyNodeTransition(ctx, pool,
		latestTransitionArgs,
		baseStateArgs("dcn-latest", PhaseMRST, PhaseStatusFailed, PhaseMRST))
	if err != nil {
		t.Fatalf("ApplyNodeTransition latest: %v", err)
	}

	failedTransitionArgs := baseTransitionArgs(run.ID, "dcn-failed", NodeTransitionPhaseFailed, PhaseMNST)
	failedTransitionArgs.Reason = nil
	applyTransitionForTest(t, ctx, pool,
		failedTransitionArgs,
		baseStateArgs("dcn-failed", PhaseMNST, PhaseStatusFailed, PhaseMNST))

	got, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
		Scope:             testPipelineScope(),
		DatacenterNodeIDs: []string{"dcn-latest", "dcn-failed", "dcn-missing"},
	})
	if err != nil {
		t.Fatalf("GetNodeLastTransitions: %v", err)
	}
	byNodeID := make(map[string]NodeLastTransition, len(got))
	for _, nodeTransition := range got {
		if _, dup := byNodeID[nodeTransition.DatacenterNodeID]; dup {
			t.Errorf("duplicate entry for %s", nodeTransition.DatacenterNodeID)
		}
		byNodeID[nodeTransition.DatacenterNodeID] = nodeTransition
	}
	want := map[string]NodeTransitionType{
		"dcn-latest": NodeTransitionPhaseFailed,
		"dcn-failed": NodeTransitionPhaseFailed,
	}
	if len(byNodeID) != len(want) {
		t.Errorf("got %v, want %v", byNodeID, want)
	}
	for nodeID, transitionType := range want {
		if byNodeID[nodeID].TransitionType != transitionType {
			t.Errorf("%s transition type = %q, want %q", nodeID, byNodeID[nodeID].TransitionType, transitionType)
		}
	}
	if _, ok := byNodeID["dcn-missing"]; ok {
		t.Error("node without a state row must be absent from the result")
	}

	latest := byNodeID["dcn-latest"]
	if latest.CurrentPhase != PhaseMRST {
		t.Errorf("current phase = %q, want %q", latest.CurrentPhase, PhaseMRST)
	}
	if latest.CurrentPhaseStatus != PhaseStatusFailed {
		t.Errorf("current phase status = %q, want %q", latest.CurrentPhaseStatus, PhaseStatusFailed)
	}
	if latest.ReasonCode != ReasonCodeFailureCapExceeded {
		t.Errorf("reason code = %q, want %q", latest.ReasonCode, ReasonCodeFailureCapExceeded)
	}
	if latest.Reason == nil || *latest.Reason != latestReason {
		t.Errorf("reason = %v, want %q", latest.Reason, latestReason)
	}
	if !latest.CreatedAt.Equal(latestTransition.CreatedAt) {
		t.Errorf("transition created_at = %s, want %s", latest.CreatedAt, latestTransition.CreatedAt)
	}
	if failed := byNodeID["dcn-failed"]; failed.Reason != nil {
		t.Errorf("nil transition reason = %q, want nil", *failed.Reason)
	}

	t.Run("latest transition of the requested types", func(t *testing.T) {
		for _, step := range []struct {
			node       string
			transition NodeTransitionType
			status     PhaseStatusType
		}{
			{"dcn-routed", NodeTransitionRoutedToBreakfix, PhaseStatusFailed},
			{"dcn-routed", NodeTransitionPhaseSkipped, PhaseStatusSkipped},
			{"dcn-moved", NodeTransitionRoutedToBreakfix, PhaseStatusFailed},
			{"dcn-moved", NodeTransitionMovedToNextPhaseReservation, PhaseStatusPassed},
			{"dcn-moved", NodeTransitionPhaseSkipped, PhaseStatusSkipped},
		} {
			applyTransitionForTest(t, ctx, pool,
				baseTransitionArgs(run.ID, step.node, step.transition, PhaseSNST),
				baseStateArgs(step.node, PhaseSNST, step.status, PhaseSNST))
		}
		got, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
			Scope:             testPipelineScope(),
			DatacenterNodeIDs: []string{"dcn-routed", "dcn-moved", "dcn-failed"},
			ApplyResets:       true,
			TransitionTypes:   []NodeTransitionType{NodeTransitionRoutedToBreakfix, NodeTransitionMovedToNextPhaseReservation},
		})
		if err != nil {
			t.Fatalf("GetNodeLastTransitions: %v", err)
		}
		types := map[string]NodeTransitionType{}
		for _, row := range got {
			types[row.DatacenterNodeID] = row.TransitionType
		}
		want := map[string]NodeTransitionType{"dcn-routed": NodeTransitionRoutedToBreakfix, "dcn-moved": NodeTransitionMovedToNextPhaseReservation}
		if !maps.Equal(types, want) {
			t.Errorf("types = %v, want %v: a later row of another type must not hide the routing, a later handoff must end it, and a node with neither is absent", types, want)
		}
	})

	t.Run("a reset after the routed row hides it", func(t *testing.T) {
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, "dcn-reset-routed", NodeTransitionRoutedToBreakfix, PhaseSNST),
			baseStateArgs("dcn-reset-routed", PhaseSNST, PhaseStatusFailed, PhaseSNST))
		// the reset lands between the backdated row and now, so the test stays clock-independent
		if _, err := pool.Exec(ctx, `
			UPDATE screentest_pipeline_node_transitions SET created_at = NOW() - INTERVAL '2 hours'
			WHERE tenant_uuid = $1 AND datacenter_node_id = 'dcn-reset-routed'
		`, tenantUUID); err != nil {
			t.Fatalf("back-date routed row: %v", err)
		}
		if err := insertScreentestResets(ctx, pool, "tester", insertScreentestResetsArgs{
			Scope:             testPipelineScope(),
			DatacenterNodeIDs: []string{"dcn-reset-routed"},
			ResetAt:           time.Now().Add(-time.Hour),
		}); err != nil {
			t.Fatalf("insertScreentestResets: %v", err)
		}
		read := func(applyResets bool) []NodeLastTransition {
			t.Helper()
			got, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
				Scope:             testPipelineScope(),
				DatacenterNodeIDs: []string{"dcn-reset-routed"},
				ApplyResets:       applyResets,
				TransitionTypes:   []NodeTransitionType{NodeTransitionRoutedToBreakfix},
			})
			if err != nil {
				t.Fatalf("GetNodeLastTransitions(ApplyResets=%t): %v", applyResets, err)
			}
			return got
		}
		if got := read(true); len(got) != 0 {
			t.Errorf("with resets applied = %v, want the routed row hidden", got)
		}
		if got := read(false); len(got) != 1 || got[0].TransitionType != NodeTransitionRoutedToBreakfix {
			t.Errorf("without resets = %v, want the routed row", got)
		}
	})

	t.Run("a newer handoff under another pipeline scope leaves this scope's read alone", func(t *testing.T) {
		otherRun := createPipelineRunWithIdentity(t, ctx, pool, tenantUUID, "typed-other-scope", "other.star", "other_main")
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(otherRun.ID, "dcn-routed", NodeTransitionMovedToNextPhaseReservation, PhaseSNST),
			baseStateArgs("dcn-routed", PhaseSNST, PhaseStatusPassed, PhaseSNST))
		got, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
			Scope:             testPipelineScope(),
			DatacenterNodeIDs: []string{"dcn-routed"},
			TransitionTypes:   []NodeTransitionType{NodeTransitionRoutedToBreakfix, NodeTransitionMovedToNextPhaseReservation},
		})
		if err != nil {
			t.Fatalf("GetNodeLastTransitions: %v", err)
		}
		if len(got) != 1 || got[0].TransitionType != NodeTransitionRoutedToBreakfix {
			t.Errorf("got %v, want the routing under this scope untouched by the other scope's handoff", got)
		}
	})

	t.Run("scope isolation", func(t *testing.T) {
		other, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
			Scope:             PipelineScope{ScriptName: "other.star", EntrypointName: "other_main"},
			DatacenterNodeIDs: []string{"dcn-latest"},
		})
		if err != nil {
			t.Fatalf("GetNodeLastTransitions: %v", err)
		}
		if len(other) != 0 {
			t.Errorf("expected no rows under a different scope, got %v", other)
		}
	})

	t.Run("tenant isolation", func(t *testing.T) {
		other, err := GetNodeLastTransitions(ctxWithTenant(t, uuid.New()), pool, GetNodeLastTransitionsArgs{
			Scope:             testPipelineScope(),
			DatacenterNodeIDs: []string{"dcn-latest"},
		})
		if err != nil {
			t.Fatalf("GetNodeLastTransitions: %v", err)
		}
		if len(other) != 0 {
			t.Errorf("expected no rows under another tenant, got %v", other)
		}
	})
}

// the pass-verdict set: every PHASE_PASSED row inside the cutoffs aggregates
// per node beside its current story — the story can sit phases past a pass
// verdict (a movement-deferred pass under its group's wait rows), and only
// the set can tell that verdict's first write from a restatement. A reset
// cutoff between two passes disowns only the older one, so a rerun's pass
// reads as a first write again
func TestGetNodeLastTransitionsPassedPhases(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "passed-phases")

	// dcn-passes: an SNST pass behind a reset, an MNST pass and a WLST wait
	// after it; dcn-waits: a wait only, so its set reads empty, not absent
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-passes", NodeTransitionPhasePassed, PhaseSNST),
		baseStateArgs("dcn-passes", PhaseSNST, PhaseStatusPassed, PhaseMNST))
	if _, err := pool.Exec(ctx, `
		UPDATE screentest_pipeline_node_transitions SET created_at = NOW() - INTERVAL '2 hours'
		WHERE tenant_uuid = $1 AND datacenter_node_id = 'dcn-passes' AND phase = $2
	`, tenantUUID, PhaseSNST); err != nil {
		t.Fatalf("back-date SNST pass: %v", err)
	}
	// the cutoff must fall between the two passes; backdating the first keeps the test clock-independent
	cutoff := time.Now().Add(-time.Hour)
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-passes", NodeTransitionPhasePassed, PhaseMNST),
		baseStateArgs("dcn-passes", PhaseMNST, PhaseStatusPassed, PhaseWLST))
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-passes", NodeTransitionPhaseSkipped, PhaseWLST),
		baseStateArgs("dcn-passes", PhaseWLST, PhaseStatusSkipped, PhaseWLST))
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-waits", NodeTransitionPhaseSkipped, PhaseSNST),
		baseStateArgs("dcn-waits", PhaseSNST, PhaseStatusSkipped, PhaseSNST))

	read := func(applyResets bool) map[string]NodeLastTransition {
		t.Helper()
		got, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
			Scope:               testPipelineScope(),
			DatacenterNodeIDs:   []string{"dcn-passes", "dcn-waits"},
			ApplyResets:         applyResets,
			IncludePassedPhases: true,
		})
		if err != nil {
			t.Fatalf("GetNodeLastTransitions(ApplyResets=%t): %v", applyResets, err)
		}
		byNodeID := make(map[string]NodeLastTransition, len(got))
		for _, nodeTransition := range got {
			byNodeID[nodeTransition.DatacenterNodeID] = nodeTransition
		}
		return byNodeID
	}

	// the flag gates the join whole: off, a node with PHASE_PASSED rows on
	// its record still reads an empty set
	withoutFlag, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
		Scope:             testPipelineScope(),
		DatacenterNodeIDs: []string{"dcn-passes"},
	})
	if err != nil {
		t.Fatalf("GetNodeLastTransitions(IncludePassedPhases=false): %v", err)
	}
	if len(withoutFlag) != 1 || len(withoutFlag[0].PassedPhases) != 0 {
		t.Errorf("passed phases = %v, want empty with the flag off", withoutFlag)
	}

	got := read(false)
	if passed := got["dcn-passes"].PassedPhases; len(passed) != 2 ||
		!slices.Contains(passed, PhaseSNST) || !slices.Contains(passed, PhaseMNST) {
		t.Errorf("passed phases = %v, want both verdicts beside the later wait story", passed)
	}
	if passed := got["dcn-waits"].PassedPhases; len(passed) != 0 {
		t.Errorf("passed phases = %v, want an empty set for a node with no pass rows", passed)
	}

	if err := insertScreentestResets(ctx, pool, "tester", insertScreentestResetsArgs{
		Scope:             testPipelineScope(),
		DatacenterNodeIDs: []string{"dcn-passes"},
		ResetAt:           cutoff,
	}); err != nil {
		t.Fatalf("insertScreentestResets: %v", err)
	}
	got = read(true)
	if passed := got["dcn-passes"].PassedPhases; len(passed) != 1 || passed[0] != PhaseMNST {
		t.Errorf("passed phases = %v, want only the post-reset verdict: the cutoff disowns the SNST pass with its story", passed)
	}
}

// with ApplyResets, a pipeline-wide reset cutoff newer than the referenced
// transition hides the story: the projection row can outlive the reset's
// state clear, and a story the reset forgot must read as no story.
// Test-scoped cutoffs deliberately do not apply, a cutoff older than the
// transition hides nothing, and a never-reset node is unaffected. Without
// ApplyResets no cutoff applies at all — the pre-flag read, verbatim
func TestGetNodeLastTransitionsResetFlag(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "reset-aware")

	allNodes := []string{"dcn-reset", "dcn-test-reset", "dcn-never-reset"}
	for _, nodeID := range allNodes {
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseFailed, PhaseSNST),
			baseStateArgs(nodeID, PhaseSNST, PhaseStatusFailed, PhaseSNST))
	}

	// dcn-reset gets a pipeline-wide cutoff after its transition; dcn-test-reset
	// gets a test-targeted cutoff after it and a pipeline-wide one before it;
	// dcn-never-reset gets no cutoff row
	reset := func(nodeID string, resetAt time.Time, testScript, testWorkflow string) {
		t.Helper()
		if err := insertScreentestResets(ctx, pool, "tester", insertScreentestResetsArgs{
			Scope:             testPipelineScope(),
			DatacenterNodeIDs: []string{nodeID},
			ResetAt:           resetAt,
			TestScriptName:    testScript,
			TestWorkflowName:  testWorkflow,
		}); err != nil {
			t.Fatalf("insertScreentestResets: %v", err)
		}
	}
	reset("dcn-reset", time.Now().Add(time.Hour), "", "")
	reset("dcn-test-reset", time.Now().Add(time.Hour), "st", "snst")
	reset("dcn-test-reset", time.Now().Add(-time.Hour), "", "")

	read := func(applyResets bool) map[string]bool {
		t.Helper()
		got, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{
			Scope:             testPipelineScope(),
			DatacenterNodeIDs: allNodes,
			ApplyResets:       applyResets,
		})
		if err != nil {
			t.Fatalf("GetNodeLastTransitions(ApplyResets=%t): %v", applyResets, err)
		}
		nodes := make(map[string]bool, len(got))
		for _, nodeTransition := range got {
			nodes[nodeTransition.DatacenterNodeID] = true
		}
		return nodes
	}

	t.Run("ApplyResets hides stories behind any cutoff, test-targeted included", func(t *testing.T) {
		got := read(true)
		if len(got) != 1 || !got["dcn-never-reset"] {
			t.Errorf("got %v, want only dcn-never-reset: both cutoff flavors disown an older story", got)
		}
	})

	t.Run("without ApplyResets every recorded story survives", func(t *testing.T) {
		got := read(false)
		if len(got) != len(allNodes) {
			t.Errorf("got %v, want all of %v: false must not consult resets", got, allNodes)
		}
	})
}

func TestApplyNodeTransitionIsIdempotentForSamePayload(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "idempotent-transition")
	nodeID := "dcn-idempotent"

	transitionArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST)
	stateArgs := baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST)

	firstTransition, firstState, err := ApplyNodeTransition(ctx, pool, transitionArgs, stateArgs)
	if err != nil {
		t.Fatalf("first ApplyNodeTransition: %v", err)
	}
	secondTransition, secondState, err := ApplyNodeTransition(ctx, pool, transitionArgs, stateArgs)
	if err != nil {
		t.Fatalf("second ApplyNodeTransition: %v", err)
	}

	if secondTransition.ID != firstTransition.ID {
		t.Fatalf("replayed transition ID = %d, want %d", secondTransition.ID, firstTransition.ID)
	}
	if secondState.LastTransitionID == nil || *secondState.LastTransitionID != firstTransition.ID {
		t.Fatalf("replayed state last_transition_id = %v, want %d", secondState.LastTransitionID, firstTransition.ID)
	}
	if firstState.LastTransitionID == nil || *firstState.LastTransitionID != firstTransition.ID {
		t.Fatalf("first state last_transition_id = %v, want %d", firstState.LastTransitionID, firstTransition.ID)
	}
	if got := countTransitions(t, ctx, pool, run.ID, nodeID); got != 1 {
		t.Fatalf("transition count = %d, want 1", got)
	}
}

// Exact-replay (same transition_id) with a divergent NodeStateArgs must NOT rewrite the projection.
// The strict tuple-< predicate in upsertNodeState filters out the UPDATE on exact replay, and the
// pgx.ErrNoRows fallback returns the canonical existing state instead. Without this fix, the caller
// could silently rewrite every state field while last_transition_id stays pinned to the same row,
// drifting the projection away from its anchoring transition.
func TestApplyNodeTransitionExactReplayIgnoresDivergentState(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "exact-replay-divergent-state")
	nodeID := "dcn-exact-replay-divergent-state"

	transitionArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST)
	firstStateArgs := baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST)

	firstTransition, firstState, err := ApplyNodeTransition(ctx, pool, transitionArgs, firstStateArgs)
	if err != nil {
		t.Fatalf("first ApplyNodeTransition: %v", err)
	}

	// Replay with the SAME transitionArgs but a divergent state: different NextStep + CurrentPhaseStatus.
	divergentStateArgs := baseStateArgs(nodeID, PhaseSNST, PhaseStatusPassed, PhaseMNST)
	_, replayedState, err := ApplyNodeTransition(ctx, pool, transitionArgs, divergentStateArgs)
	if err != nil {
		t.Fatalf("replay ApplyNodeTransition: %v", err)
	}

	// The returned state should be the canonical post-state from the first write, not the divergent input.
	if replayedState.NextStep != firstState.NextStep {
		t.Fatalf("replayed state next_step = %s, want %s (divergent state input must not overwrite)",
			replayedState.NextStep, firstState.NextStep)
	}
	if replayedState.CurrentPhaseStatus != firstState.CurrentPhaseStatus {
		t.Fatalf("replayed state current_phase_status = %s, want %s",
			replayedState.CurrentPhaseStatus, firstState.CurrentPhaseStatus)
	}
	if replayedState.LastTransitionID == nil || *replayedState.LastTransitionID != firstTransition.ID {
		t.Fatalf("replayed state last_transition_id = %v, want %d", replayedState.LastTransitionID, firstTransition.ID)
	}

	// The persisted state should also reflect the original write, not the divergent input.
	persisted, err := GetNodeState(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeState: %v", err)
	}
	if persisted.NextStep != firstState.NextStep {
		t.Fatalf("persisted state next_step = %s, want %s", persisted.NextStep, firstState.NextStep)
	}
}

// Terminal handoff transitions (ROUTED_TO_UNHEALTHY, MOVED_TO_HEALTHY) have no phase semantic, but
// the transition table's unique key includes phase. recordNodeTransition collapses the caller's phase
// to PhaseNone for these types so two replays from paths with different "last-known phase" values
// converge on a single row instead of double-counting handoffs.
func TestApplyNodeTransitionTerminalHandoffIsIdempotentAcrossPhases(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "terminal-handoff-idempotent")
	nodeID := "dcn-terminal-handoff"

	// first caller still has the last-known phase (WLST) in scope when recording the handoff
	firstArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionMovedToHealthy, PhaseWLST)
	firstState := baseStateArgs(nodeID, PhaseNone, PhaseStatusPassed, PhaseNone)
	firstTransition, _, err := ApplyNodeTransition(ctx, pool, firstArgs, firstState)
	if err != nil {
		t.Fatalf("first ApplyNodeTransition: %v", err)
	}
	if firstTransition.Phase != PhaseNone {
		t.Fatalf("first transition phase = %s, want %s (terminal handoff must be normalized)", firstTransition.Phase, PhaseNone)
	}

	// replay from a path that already reset CurrentPhase to NONE
	secondArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionMovedToHealthy, PhaseNone)
	secondTransition, _, err := ApplyNodeTransition(ctx, pool, secondArgs, firstState)
	if err != nil {
		t.Fatalf("second ApplyNodeTransition: %v", err)
	}
	if secondTransition.ID != firstTransition.ID {
		t.Fatalf("replayed terminal handoff transition ID = %d, want %d (must converge on same row)",
			secondTransition.ID, firstTransition.ID)
	}
	if got := countTransitions(t, ctx, pool, run.ID, nodeID); got != 1 {
		t.Fatalf("terminal handoff transition count = %d, want 1", got)
	}
}

func TestApplyNodeTransitionRejectsPipelineRunTenantMismatch(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)

	run := createPipelineRun(t, ctxA, pool, tenantA, "transition-run-tenant-mismatch")

	nodeID := "dcn-run-tenant-mismatch"
	_, _, err := ApplyNodeTransition(ctxB, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	)
	if err == nil {
		t.Fatal("ApplyNodeTransition succeeded, want pipeline run tenant mismatch")
	}
	if !strings.Contains(err.Error(), "not found for tenant") {
		t.Fatalf("ApplyNodeTransition error = %v, want run tenant mismatch", err)
	}

	if got := countTransitions(t, ctxA, pool, run.ID, nodeID); got != 0 {
		t.Fatalf("transition count = %d, want 0", got)
	}
}

func TestApplyNodeTransitionDoesNotRewindStateOnStaleReplay(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "stale-replay")
	nodeID := "dcn-stale-replay"

	oldTransitionArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST)
	oldStateArgs := baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST)
	oldTransition, _, err := ApplyNodeTransition(ctx, pool, oldTransitionArgs, oldStateArgs)
	if err != nil {
		t.Fatalf("old ApplyNodeTransition: %v", err)
	}

	oldTime := time.Now().UTC().Add(-1 * time.Hour)
	forceTransitionTime(t, ctx, pool, oldTransition.ID, oldTime)
	forceNodeStateTransitionTime(t, ctx, pool, nodeID, oldTime)

	newTransitionArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhasePassed, PhaseSNST)
	newStateArgs := baseStateArgs(nodeID, PhaseSNST, PhaseStatusPassed, PhaseMNST)
	newTransition, _, err := ApplyNodeTransition(ctx, pool, newTransitionArgs, newStateArgs)
	if err != nil {
		t.Fatalf("new ApplyNodeTransition: %v", err)
	}

	replayedTransition, replayedState, err := ApplyNodeTransition(ctx, pool, oldTransitionArgs, oldStateArgs)
	if err != nil {
		t.Fatalf("stale replay ApplyNodeTransition: %v", err)
	}
	if replayedTransition.ID != oldTransition.ID {
		t.Fatalf("replayed transition ID = %d, want old transition %d", replayedTransition.ID, oldTransition.ID)
	}
	if replayedState.LastTransitionID == nil || *replayedState.LastTransitionID != newTransition.ID {
		t.Fatalf("replayed state last_transition_id = %v, want newer transition %d", replayedState.LastTransitionID, newTransition.ID)
	}
	if replayedState.CurrentPhaseStatus != PhaseStatusPassed {
		t.Fatalf("replayed state current_phase_status = %s, want %s", replayedState.CurrentPhaseStatus, PhaseStatusPassed)
	}
	if replayedState.NextStep != PhaseMNST {
		t.Fatalf("replayed state next_step = %s, want %s", replayedState.NextStep, PhaseMNST)
	}
}

// Exercises the unexported helpers inside a manually-managed transaction to verify the rollback
// contract ApplyNodeTransition relies on: if anything fails between recordNodeTransition and
// tx.Commit, both writes must disappear. The helpers are package-private but tests live in the
// same package, so we can drive the tx directly.
func TestApplyNodeTransitionRollsBackBothWritesOnFailure(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "rollback")
	nodeID := "dcn-rollback"

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("pool.Begin: %v", err)
	}

	transition, err := recordNodeTransition(ctx, tx, tenantUUID,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST))
	if err != nil {
		t.Fatalf("recordNodeTransition: %v", err)
	}

	if _, err := upsertNodeState(ctx, tx, tenantUUID, nodeStateUpsertArgs{
		NodeStateArgs:    baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		ScriptName:       testPipelineScriptName,
		EntrypointName:   testPipelineEntrypointName,
		LastTransitionID: transition.ID,
		LastTransitionAt: transition.CreatedAt,
	}); err != nil {
		t.Fatalf("upsertNodeState: %v", err)
	}

	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if got := countTransitions(t, ctx, pool, run.ID, nodeID); got != 0 {
		t.Fatalf("transition count = %d after rollback, want 0", got)
	}
	if got := countNodeStates(t, ctx, pool, nodeID); got != 0 {
		t.Fatalf("node_state count = %d after rollback, want 0", got)
	}
}

func TestBatchApplyNodeTransitionWritesEveryNode(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "batch-writes")
	nodeIDs := []string{"dcn-batch-1", "dcn-batch-2", "dcn-batch-3"}

	args := make([]ApplyNodeTransitionArgs, 0, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		args = append(args, ApplyNodeTransitionArgs{
			Transition: baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
			State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		})
	}

	transitions, states, failures, err := BatchApplyNodeTransition(ctx, pool, args)
	if err != nil {
		t.Fatalf("BatchApplyNodeTransition: %v", err)
	}
	if len(failures) != 0 {
		t.Fatalf("failures = %+v, want none", failures)
	}
	if len(transitions) != len(nodeIDs) {
		t.Fatalf("transitions = %d, want %d", len(transitions), len(nodeIDs))
	}
	if len(states) != len(nodeIDs) {
		t.Fatalf("states = %d, want %d", len(states), len(nodeIDs))
	}
	for i, nodeID := range nodeIDs {
		if transitions[i].DatacenterNodeID != nodeID {
			t.Errorf("transitions[%d].DatacenterNodeID = %s, want %s", i, transitions[i].DatacenterNodeID, nodeID)
		}
		if states[i].DatacenterNodeID != nodeID {
			t.Errorf("states[%d].DatacenterNodeID = %s, want %s", i, states[i].DatacenterNodeID, nodeID)
		}
		if got := countTransitions(t, ctx, pool, run.ID, nodeID); got != 1 {
			t.Errorf("node %s transition count = %d, want 1", nodeID, got)
		}
	}
}

func TestBatchApplyNodeTransitionEmptyIsNoOp(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)

	transitions, states, failures, err := BatchApplyNodeTransition(ctx, pool, nil)
	if err != nil {
		t.Fatalf("BatchApplyNodeTransition on empty input: %v", err)
	}
	if len(transitions) != 0 || len(states) != 0 || len(failures) != 0 {
		t.Fatalf("empty batch returned %d transitions, %d states and %d failures, want 0, 0 and 0",
			len(transitions), len(states), len(failures))
	}
}

// identical entries for one node collapse through the transition upsert, as separate calls always did
func TestBatchApplyNodeTransitionCollapsesIdenticalEntries(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "batch-duplicate")
	nodeID := "dcn-batch-duplicate"

	pair := ApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	}

	_, _, failures, err := BatchApplyNodeTransition(ctx, pool, []ApplyNodeTransitionArgs{pair, pair})
	if err != nil || len(failures) != 0 {
		t.Fatalf("err = %v, failures = %+v, want identical entries to land without error", err, failures)
	}
	if got := countTransitions(t, ctx, pool, run.ID, nodeID); got != 1 {
		t.Fatalf("transition count = %d, want the identical entries collapsed to 1", got)
	}
}

func TestBatchApplyNodeTransitionRejectsMixedPipelineRun(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	runA := createPipelineRun(t, ctx, pool, tenantUUID, "batch-mixed-a")
	runB := createPipelineRun(t, ctx, pool, tenantUUID, "batch-mixed-b")

	args := []ApplyNodeTransitionArgs{
		{
			Transition: baseTransitionArgs(runA.ID, "dcn-mixed-1", NodeTransitionPhaseStarted, PhaseSNST),
			State:      baseStateArgs("dcn-mixed-1", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		},
		{
			Transition: baseTransitionArgs(runB.ID, "dcn-mixed-2", NodeTransitionPhaseStarted, PhaseSNST),
			State:      baseStateArgs("dcn-mixed-2", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		},
	}

	_, _, _, err := BatchApplyNodeTransition(ctx, pool, args)
	if err == nil {
		t.Fatal("BatchApplyNodeTransition returned nil error for a mixed pipeline_run_id batch, want rejection")
	}
	if got := countTransitions(t, ctx, pool, runA.ID, "dcn-mixed-1"); got != 0 {
		t.Fatalf("runA transition count = %d after rejected batch, want 0", got)
	}
}

// The batch path must keep the per-node replay semantics the single-node path is tested for:
// replaying the same payload returns the original transition rather than writing a second row.
func TestBatchApplyNodeTransitionIsIdempotentForSamePayload(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "batch-idempotent")
	nodeID := "dcn-batch-idempotent"

	args := []ApplyNodeTransitionArgs{{
		Transition: baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	}}

	firstTransitions, _, _, err := BatchApplyNodeTransition(ctx, pool, args)
	if err != nil {
		t.Fatalf("first BatchApplyNodeTransition: %v", err)
	}
	secondTransitions, secondStates, _, err := BatchApplyNodeTransition(ctx, pool, args)
	if err != nil {
		t.Fatalf("second BatchApplyNodeTransition: %v", err)
	}

	if secondTransitions[0].ID != firstTransitions[0].ID {
		t.Fatalf("replayed transition ID = %d, want %d", secondTransitions[0].ID, firstTransitions[0].ID)
	}
	if secondStates[0].LastTransitionID == nil || *secondStates[0].LastTransitionID != firstTransitions[0].ID {
		t.Fatalf("replayed state last_transition_id = %v, want %d", secondStates[0].LastTransitionID, firstTransitions[0].ID)
	}
	if got := countTransitions(t, ctx, pool, run.ID, nodeID); got != 1 {
		t.Fatalf("transition count = %d, want 1", got)
	}
}

// failNthBegin wraps a pool and refuses one node's transaction, so the batch has a genuine per-row
// write failure. Nothing in the transition or state payload can fail for one row and succeed for
// another — there is no per-row constraint to violate — so the transaction boundary is where the
// isolation has to be exercised.
type failNthBegin struct {
	txBeginner
	failOn int
	calls  int
}

func (f *failNthBegin) Begin(ctx context.Context) (pgx.Tx, error) {
	f.calls++
	if f.calls == f.failOn {
		return nil, errors.New("simulated begin failure")
	}
	return f.txBeginner.Begin(ctx)
}

// One node failing must not cost the others their writes. Event-derived transitions are only
// emitted on the tick the event happened, so a whole-batch rollback would lose them permanently.
func TestBatchApplyNodeTransitionIsolatesAFailedNode(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "batch-isolation")
	nodeIDs := []string{"dcn-iso-1", "dcn-iso-2", "dcn-iso-3"}

	args := make([]ApplyNodeTransitionArgs, 0, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		args = append(args, ApplyNodeTransitionArgs{
			Transition: baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
			State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		})
	}

	db := &failNthBegin{txBeginner: pool, failOn: 2}
	transitions, states, failures, err := BatchApplyNodeTransition(ctx, db, args)
	if err != nil {
		t.Fatalf("BatchApplyNodeTransition: %v", err)
	}

	if len(failures) != 1 || failures[0].DatacenterNodeID != "dcn-iso-2" {
		t.Fatalf("failures = %+v, want exactly dcn-iso-2", failures)
	}
	if len(transitions) != 2 || len(states) != 2 {
		t.Fatalf("got %d transitions and %d states, want 2 and 2", len(transitions), len(states))
	}

	if got := countTransitions(t, ctx, pool, run.ID, "dcn-iso-1"); got != 1 {
		t.Errorf("dcn-iso-1 transition count = %d, want 1", got)
	}
	if got := countTransitions(t, ctx, pool, run.ID, "dcn-iso-3"); got != 1 {
		t.Errorf("dcn-iso-3 transition count = %d, want 1", got)
	}
	if got := countTransitions(t, ctx, pool, run.ID, "dcn-iso-2"); got != 0 {
		t.Errorf("dcn-iso-2 transition count = %d, want 0", got)
	}
}

func TestGetNodeStateReturnsCurrentProjection(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "get-node-state")
	nodeID := "dcn-get-node-state"

	transition, _, err := ApplyNodeTransition(ctx, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	)
	if err != nil {
		t.Fatalf("ApplyNodeTransition: %v", err)
	}

	state, err := GetNodeState(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeState: %v", err)
	}

	if state.DatacenterNodeID != nodeID {
		t.Fatalf("datacenter_node_id = %s, want %s", state.DatacenterNodeID, nodeID)
	}
	if state.TenantUUID != tenantUUID {
		t.Fatalf("tenant_uuid = %s, want %s", state.TenantUUID, tenantUUID)
	}
	if state.CurrentPhase != PhaseSNST {
		t.Fatalf("current_phase = %s, want %s", state.CurrentPhase, PhaseSNST)
	}
	if state.CurrentPhaseStatus != PhaseStatusInProgress {
		t.Fatalf("current_phase_status = %s, want %s", state.CurrentPhaseStatus, PhaseStatusInProgress)
	}
	if state.NextStep != PhaseSNST {
		t.Fatalf("next_step = %s, want %s", state.NextStep, PhaseSNST)
	}
	if state.LastTransitionID == nil || *state.LastTransitionID != transition.ID {
		t.Fatalf("last_transition_id = %v, want %d", state.LastTransitionID, transition.ID)
	}
}

// Verifies the SQL-level tenant filter: a row owned by another tenant is indistinguishable from
// "no such row" — cross-tenant data never reaches Go. The wrapped error is pgx.ErrNoRows, same as
// a genuinely missing row.
func TestGetNodeStateReturnsErrNoRowsForCrossTenantRead(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)
	run := createPipelineRun(t, ctxA, pool, tenantA, "cross-tenant-read")
	nodeID := "dcn-cross-tenant-read"

	if _, _, err := ApplyNodeTransition(ctxA, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	); err != nil {
		t.Fatalf("ApplyNodeTransition (tenant A): %v", err)
	}

	_, err := GetNodeState(ctxB, pool, nodeID, testPipelineScope())
	if err == nil {
		t.Fatal("GetNodeState with wrong tenant succeeded, want ErrNoRows-wrapped error")
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("GetNodeState error = %v, want wraps pgx.ErrNoRows", err)
	}
}

// Locks in the contract of resolveTenantFromContext: returns the parsed UUID when context has a
// real tenant, errors when missing, errors when the value is the zero UUID. No DB required.
func TestResolveTenantFromContext(t *testing.T) {
	realTenant := uuid.New()

	cases := []struct {
		name        string
		ctx         context.Context
		wantUUID    uuid.UUID
		wantErr     bool
		wantErrPart string
	}{
		{
			name:     "returns parsed UUID when context has a real tenant",
			ctx:      tenantcontext.WithTenantUUIDInContext(context.Background(), realTenant.String()),
			wantUUID: realTenant,
			wantErr:  false,
		},
		{
			name:        "errors when tenant is not in context",
			ctx:         context.Background(),
			wantErr:     true,
			wantErrPart: "not present in context",
		},
		{
			name:        "errors when tenant is the zero UUID",
			ctx:         tenantcontext.WithTenantUUIDInContext(context.Background(), uuid.Nil.String()),
			wantErr:     true,
			wantErrPart: "zero UUID",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveTenantFromContext(tc.ctx)
			if tc.wantErr {
				if err == nil {
					t.Fatal("resolveTenantFromContext succeeded, want error")
				}
				if !strings.Contains(err.Error(), tc.wantErrPart) {
					t.Fatalf("resolveTenantFromContext error = %v, want substring %q", err, tc.wantErrPart)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveTenantFromContext: %v", err)
			}
			if got != tc.wantUUID {
				t.Fatalf("resolveTenantFromContext = %s, want %s", got, tc.wantUUID)
			}
		})
	}
}

func TestGetNodeTransitionsReturnsAllRuns(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	runOne := createPipelineRun(t, ctx, pool, tenantUUID, "transitions-run-one")
	runTwo := createPipelineRun(t, ctx, pool, tenantUUID, "transitions-run-two")
	nodeID := "dcn-transition-scope"

	if _, _, err := ApplyNodeTransition(ctx, pool,
		baseTransitionArgs(runOne.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	); err != nil {
		t.Fatalf("ApplyNodeTransition run one: %v", err)
	}
	if _, _, err := ApplyNodeTransition(ctx, pool,
		baseTransitionArgs(runTwo.ID, nodeID, NodeTransitionPhasePassed, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusPassed, PhaseMNST),
	); err != nil {
		t.Fatalf("ApplyNodeTransition run two: %v", err)
	}

	allTransitions, err := GetNodeTransitions(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	if len(allTransitions) != 2 {
		t.Fatalf("all transition count = %d, want 2", len(allTransitions))
	}
	if allTransitions[0].PipelineRunID == nil || *allTransitions[0].PipelineRunID != runOne.ID ||
		allTransitions[1].PipelineRunID == nil || *allTransitions[1].PipelineRunID != runTwo.ID {
		t.Fatalf("transitions out of chronological order: got %v then %v, want %d then %d",
			allTransitions[0].PipelineRunID, allTransitions[1].PipelineRunID, runOne.ID, runTwo.ID)
	}
}

func TestRecordNodeTransitionPersistsScopeFromRun(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "scope-from-run")
	nodeID := "dcn-scope-from-run"

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	)

	transitions, err := GetNodeTransitions(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	if len(transitions) != 1 {
		t.Fatalf("want 1 transition, got %d", len(transitions))
	}
	got := transitions[0]
	if got.ScriptName != testPipelineScriptName || got.EntrypointName != testPipelineEntrypointName {
		t.Fatalf("scope = (%q, %q), want (%q, %q)", got.ScriptName, got.EntrypointName, testPipelineScriptName, testPipelineEntrypointName)
	}
	if got.PipelineRunID == nil || *got.PipelineRunID != run.ID {
		t.Fatalf("pipeline_run_id = %v, want %d", got.PipelineRunID, run.ID)
	}
}

func TestGetNodeTransitionsReturnsEmptyForUnknownNode(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)

	transitions, err := GetNodeTransitions(ctx, pool, "dcn-never-seen", testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions for unknown node returned error: %v", err)
	}
	if len(transitions) != 0 {
		t.Fatalf("transitions for unknown node = %d, want empty slice", len(transitions))
	}
}

func TestGetNodeTransitionsReturnsEmptyForCrossTenantRead(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)
	run := createPipelineRun(t, ctxA, pool, tenantA, "cross-tenant-transitions")
	nodeID := "dcn-cross-tenant-transitions"

	if _, _, err := ApplyNodeTransition(ctxA, pool,
		baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	); err != nil {
		t.Fatalf("ApplyNodeTransition (tenant A): %v", err)
	}

	// Tenant B querying the same node sees nothing — SQL-level tenant filter excludes the rows.
	transitions, err := GetNodeTransitions(ctxB, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions cross-tenant returned error: %v", err)
	}
	if len(transitions) != 0 {
		t.Fatalf("cross-tenant transitions = %d, want 0", len(transitions))
	}
}

func TestGetPhaseActivityInfoReturnsReadyAndRunningByPhase(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)
	runA := createPipelineRun(t, ctxA, pool, tenantA, "phase-activity-a")
	runB := createPipelineRun(t, ctxB, pool, tenantB, "phase-activity-b")
	runOtherScope := createPipelineRunWithIdentity(t, ctxA, pool, tenantA, "phase-activity-other-scope", testOtherPipelineScriptName, testOtherPipelineEntrypointName)

	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-ready-snst", NodeTransitionMovedToNextPhaseReservation, PhaseSNST),
		baseStateArgs("dcn-ready-snst", PhaseSNST, PhaseStatusDiscovered, PhaseSNST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-running-snst", NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs("dcn-running-snst", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-ready-mnst-1", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-ready-mnst-1", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-ready-mnst-2", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-ready-mnst-2", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-running-mrst", NodeTransitionPhaseStarted, PhaseMRST),
		baseStateArgs("dcn-running-mrst", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-discovered-none", NodeTransitionMovedToNextPhaseReservation, PhaseNone),
		baseStateArgs("dcn-discovered-none", PhaseNone, PhaseStatusDiscovered, PhaseNone),
	)
	// PASSED rows with a non-NONE next_step count as ready for that next phase.
	// In production this row pattern only persists for same-reservation transitions
	// (SNST->MNST, MRST->WLST); cross-reservation passes are followed by a
	// MOVED_TO_NEXT_PHASE_RESERVATION in the same tick that overwrites the state.
	// dcn-passed-mnst represents the cross-reservation transient state directly
	// here for completeness; in practice it would never survive to read time
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-passed-snst", NodeTransitionPhasePassed, PhaseSNST),
		baseStateArgs("dcn-passed-snst", PhaseSNST, PhaseStatusPassed, PhaseMNST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-passed-mnst", NodeTransitionPhasePassed, PhaseMNST),
		baseStateArgs("dcn-passed-mnst", PhaseMNST, PhaseStatusPassed, PhaseMRST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-passed-mrst", NodeTransitionPhasePassed, PhaseMRST),
		baseStateArgs("dcn-passed-mrst", PhaseMRST, PhaseStatusPassed, PhaseWLST),
	)
	// FAILED at MNST with next_step=MNST: domain paused, node stays attributed to MNST.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-failed-mnst", NodeTransitionPhaseFailed, PhaseMNST),
		baseStateArgs("dcn-failed-mnst", PhaseMNST, PhaseStatusFailed, PhaseMNST),
	)
	// ERRORED at MRST with next_step=MRST: Temporal retrying, node stays attributed to MRST.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-errored-mrst", NodeTransitionPhaseErrored, PhaseMRST),
		baseStateArgs("dcn-errored-mrst", PhaseMRST, PhaseStatusErrored, PhaseMRST),
	)
	// SKIPPED at MNST with next_step=MRST: bypassing phase, attributed to destination MRST.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-skipped-advancing", NodeTransitionPhaseSkipped, PhaseMNST),
		baseStateArgs("dcn-skipped-advancing", PhaseMNST, PhaseStatusSkipped, PhaseMRST),
	)
	// SKIPPED with next_step=NONE: terminally excluded, must not appear in any tank.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-skipped-terminal", NodeTransitionExcluded, PhaseSNST),
		baseStateArgs("dcn-skipped-terminal", PhaseSNST, PhaseStatusSkipped, PhaseNone),
	)
	// FAILED with next_step pointing to a different phase (misrouted write): must not appear in any tank.
	// In production _on_phase_failed always writes next_step=current_phase; this guards against corrupt state.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-failed-misrouted", NodeTransitionPhaseFailed, PhaseSNST),
		baseStateArgs("dcn-failed-misrouted", PhaseSNST, PhaseStatusFailed, PhaseMNST),
	)
	// FAILED at SNST routed to breakfix (next_step=NONE): must not appear in any tank.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-failed-breakfix", NodeTransitionPhaseFailed, PhaseSNST),
		baseStateArgs("dcn-failed-breakfix", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)
	applyTransitionForTest(t, ctxB, pool,
		baseTransitionArgs(runB.ID, "dcn-other-tenant-ready-snst", NodeTransitionMovedToNextPhaseReservation, PhaseSNST),
		baseStateArgs("dcn-other-tenant-ready-snst", PhaseSNST, PhaseStatusDiscovered, PhaseSNST),
	)
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runOtherScope.ID, "dcn-other-pipeline-ready-snst", NodeTransitionMovedToNextPhaseReservation, PhaseSNST),
		baseStateArgs("dcn-other-pipeline-ready-snst", PhaseSNST, PhaseStatusDiscovered, PhaseSNST),
	)

	info, err := GetPhaseActivityInfo(ctxA, pool, testPipelineScope(), uncheckedPlacement)
	if err != nil {
		t.Fatalf("GetPhaseActivityInfo: %v", err)
	}
	got := phaseActivityInfoByPhase(info)

	// SNST: dcn-failed-misrouted (FAILED, next_step=MNST) and dcn-failed-breakfix (FAILED, next_step=NONE)
	// must not appear — misrouted and breakfix-routed writes are both invisible.
	assertPhaseActivityInfo(t, got, PhaseSNST,
		[]string{"dcn-ready-snst-host"},
		[]string{"dcn-running-snst-host"},
		nil, nil, nil,
	)
	// MNST: 2 DISCOVERED + 1 from PASSED SNST (next_step=MNST) + 1 FAILED (domain paused).
	// dcn-failed-misrouted has next_step=MNST but status=FAILED — excluded by next_step=current_phase guard.
	assertPhaseActivityInfo(t, got, PhaseMNST,
		[]string{"dcn-passed-snst-host", "dcn-ready-mnst-1-host", "dcn-ready-mnst-2-host"},
		nil,
		[]string{"dcn-failed-mnst-host"},
		nil, nil,
	)
	// MRST: 1 IN_PROGRESS + 1 from PASSED MNST (next_step=MRST) + 1 ERRORED + 1 SKIPPED advancing from MNST.
	assertPhaseActivityInfo(t, got, PhaseMRST,
		[]string{"dcn-passed-mnst-host"},
		[]string{"dcn-running-mrst-host"},
		nil,
		[]string{"dcn-errored-mrst-host"},
		[]string{"dcn-skipped-advancing-host"},
	)
	// WLST: 1 from PASSED MRST (next_step=WLST)
	assertPhaseActivityInfo(t, got, PhaseWLST,
		[]string{"dcn-passed-mrst-host"},
		nil, nil, nil, nil,
	)
	if _, ok := got[PhaseNone]; ok {
		t.Fatal("GetPhaseActivityInfo returned PhaseNone, want ignored")
	}
}

func TestGetPhaseActivityInfoReturnsEmptyForEmptyTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())

	info, err := GetPhaseActivityInfo(ctx, pool, testPipelineScope(), uncheckedPlacement)
	if err != nil {
		t.Fatalf("GetPhaseActivityInfo: %v", err)
	}
	if len(info) != 0 {
		t.Fatalf("phase activity info = %d entries, want empty (no nodes for tenant)", len(info))
	}
}

// Test bindings for the stub placement: SNST and MNST share one binding, and MRST and WLST
// the other, mirroring how the touchless pipeline maps phases to physical placements
const (
	testSNSTMNSTPhaseReservation = "test_snst_mnst_phase_reservation"
	testMRSTWLSTPhaseReservation = "test_mrst_wlst_phase_reservation"
)

// stubPlaced places each hostname at the one binding it maps to, so the reads' own logic is
// pinned apart from any platform's tables. It reads the binding expression too, so a read
// checking a node at the wrong binding fails here; each platform's own check is pinned against
// its sync's tables beside the code that uses it
type stubPlaced map[string]string

func (stubPlaced) PlacedSQL(hostnameExpr, bindingExpr string) string {
	return `EXISTS (
			SELECT 1 FROM unnest(@stub_hostnames::text[], @stub_bindings::text[]) AS p(hostname, binding)
			WHERE p.hostname = ` + hostnameExpr + ` AND p.binding = ` + bindingExpr + `
		)`
}

func (s stubPlaced) Args() map[string]any {
	hostnames, bindings := make([]string, 0, len(s)), make([]string, 0, len(s))
	for hostname, binding := range s {
		hostnames, bindings = append(hostnames, hostname), append(bindings, binding)
	}
	return map[string]any{"stub_hostnames": hostnames, "stub_bindings": bindings}
}

func (stubPlaced) Validate(phaseBindings map[PhaseType]string) error {
	if len(phaseBindings) == 0 {
		return errors.New("the stub reads each phase's binding")
	}
	return nil
}

// testPlacement checks nodes against placed over the shared phase bindings
func testPlacement(placed stubPlaced) Placement {
	return Placement{Predicate: placed, PhaseBindings: map[PhaseType]string{
		PhaseSNST: testSNSTMNSTPhaseReservation,
		PhaseMNST: testSNSTMNSTPhaseReservation,
		PhaseMRST: testMRSTWLSTPhaseReservation,
		PhaseWLST: testMRSTWLSTPhaseReservation,
	}}
}

// uncheckedPlacement counts every node off its last record
var uncheckedPlacement = Placement{Predicate: AlwaysPlaced}

// TestGetPhaseActivityInfoWithReservationsMovesStaleProjectionToMissing: a node still marked
// ready/running by the projection, but no longer in its phase's reservation, moves to Missing
// instead of appearing ready/running -- and instead of vanishing from the result entirely.
func TestGetPhaseActivityInfoWithReservationsMovesStaleProjectionToMissing(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := ctxWithTenant(t, tenantA)
	ctxB := ctxWithTenant(t, tenantB)
	runA := createPipelineRun(t, ctxA, pool, tenantA, "phase-reservation-a")
	runB := createPipelineRun(t, ctxB, pool, tenantB, "phase-reservation-b")
	runOtherScope := createPipelineRunWithIdentity(t, ctxA, pool, tenantA, "phase-reservation-other-scope", testOtherPipelineScriptName, testOtherPipelineEntrypointName)
	placed := stubPlaced{}

	// Ready in MNST, still physically in the SNST/MNST reservation -> must appear.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-mnst-live", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-mnst-live", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	placed["dcn-mnst-live-host"] = testSNSTMNSTPhaseReservation

	// Ready in MNST per the projection, but never placed in any reservation -> Missing.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-mnst-stale", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-mnst-stale", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)

	// Ready in MNST per the projection, but the platform now places it in an unrelated reservation
	// (e.g. moved to breakfix by a separate process). Missing, not ready.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-mnst-moved", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-mnst-moved", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	placed["dcn-mnst-moved-host"] = "some_other_reservation"

	// PASSED SNST with next_step=MNST, placed in the shared SNST/MNST reservation -> counted
	// ready under MNST, proving the shared-reservation mapping is honored across phases.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-snst-passed-to-mnst", NodeTransitionPhasePassed, PhaseSNST),
		baseStateArgs("dcn-snst-passed-to-mnst", PhaseSNST, PhaseStatusPassed, PhaseMNST),
	)
	placed["dcn-snst-passed-to-mnst-host"] = testSNSTMNSTPhaseReservation

	// Running in MRST, still in the MRST/WLST reservation -> must appear.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-mrst-running-live", NodeTransitionPhaseStarted, PhaseMRST),
		baseStateArgs("dcn-mrst-running-live", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
	)
	placed["dcn-mrst-running-live-host"] = testMRSTWLSTPhaseReservation

	// Running in MRST per the projection, never placed -> Missing.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-mrst-running-stale", NodeTransitionPhaseStarted, PhaseMRST),
		baseStateArgs("dcn-mrst-running-stale", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
	)

	// FAILED (stuck at MNST, domain paused) per the projection, never placed -> Missing, not
	// Failed. Exercises the FAILED branch of reservation_matched, not just ready/running.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runA.ID, "dcn-mnst-failed-stale", NodeTransitionPhaseFailed, PhaseMNST),
		baseStateArgs("dcn-mnst-failed-stale", PhaseMNST, PhaseStatusFailed, PhaseMNST),
	)

	// Cross-tenant: same shape as the live MNST node on tenant B. Tenant A's query must not
	// see it even though the reservation name matches.
	applyTransitionForTest(t, ctxB, pool,
		baseTransitionArgs(runB.ID, "dcn-other-tenant-mnst-live", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-other-tenant-mnst-live", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	placed["dcn-other-tenant-mnst-live-host"] = testSNSTMNSTPhaseReservation

	// Same tenant, different pipeline identity: node_state is global per node, so scope
	// filtering alone must exclude it even with matching placement.
	applyTransitionForTest(t, ctxA, pool,
		baseTransitionArgs(runOtherScope.ID, "dcn-other-pipeline-mnst-live", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-other-pipeline-mnst-live", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	placed["dcn-other-pipeline-mnst-live-host"] = testSNSTMNSTPhaseReservation

	info, err := GetPhaseActivityInfo(ctxA, pool, testPipelineScope(), testPlacement(placed))
	if err != nil {
		t.Fatalf("GetPhaseActivityInfo: %v", err)
	}
	got := phaseActivityInfoByPhase(info)

	assertPhaseActivityInfo(t, got, PhaseMNST,
		[]string{"dcn-mnst-live-host", "dcn-snst-passed-to-mnst-host"},
		nil, nil, nil, nil,
	)
	assertPhaseActivityInfo(t, got, PhaseMRST,
		nil,
		[]string{"dcn-mrst-running-live-host"},
		nil, nil, nil,
	)
	assertNodeIDs(t, "MNST missing", got[PhaseMNST].MissingHostnames, []string{"dcn-mnst-failed-stale-host", "dcn-mnst-moved-host", "dcn-mnst-stale-host"})
	assertNodeIDs(t, "MRST missing", got[PhaseMRST].MissingHostnames, []string{"dcn-mrst-running-stale-host"})
}

// TestGetPhaseActivityInfoUncheckedPlacementReadsTheProjection: an unchecked placement, as on
// nico, buckets a node no platform places off its projection, and nothing is missing.
func TestGetPhaseActivityInfoUncheckedPlacementReadsTheProjection(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenant := uuid.New()
	ctx := ctxWithTenant(t, tenant)
	run := createPipelineRun(t, ctx, pool, tenant, "phase-reservation-empty-map")

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-mnst-unplaced", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-mnst-unplaced", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)

	info, err := GetPhaseActivityInfo(ctx, pool, testPipelineScope(), uncheckedPlacement)
	if err != nil {
		t.Fatalf("GetPhaseActivityInfo: %v", err)
	}
	got := phaseActivityInfoByPhase(info)
	assertPhaseActivityInfo(t, got, PhaseMNST,
		[]string{"dcn-mnst-unplaced-host"},
		nil, nil, nil, nil,
	)
	assertNodeIDs(t, "MNST missing", got[PhaseMNST].MissingHostnames, nil)
}

// handoffTransitionArgs is a transition that recorded delivering the node to
// toReservation; nil is a delivery to a release role, which records none
func handoffTransitionArgs(pipelineRunID int64, nodeID string, transitionType NodeTransitionType, phase PhaseType, toReservation *string) NodeTransitionArgs {
	args := baseTransitionArgs(pipelineRunID, nodeID, transitionType, phase)
	args.ToReservation = toReservation
	return args
}

// A node counts at the reservation its last transition recorded, whatever the
// transition type: an unhealthy routing into the failed role's reservation counts
// there, which no transition-type pairing could know
func TestGetHandoffStateInfoJoinsTheRecordedReservation(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenantA, tenantB := uuid.New(), uuid.New()
	ctxA, ctxB := ctxWithTenant(t, tenantA), ctxWithTenant(t, tenantB)
	runA := createPipelineRun(t, ctxA, pool, tenantA, "handoff-join-a")
	runOtherScope := createPipelineRunWithIdentity(t, ctxA, pool, tenantA, "handoff-join-other-scope", testOtherPipelineScriptName, testOtherPipelineEntrypointName)
	failed, triage, screening := "failed_reservation", "triage_reservation", "screening_reservation"

	for _, c := range []struct {
		nodeID         string
		transitionType NodeTransitionType
		phase          PhaseType
		toReservation  *string
	}{
		{"dcn-failed-unhealthy", NodeTransitionRoutedToUnhealthy, PhaseSNST, &failed},
		{"dcn-failed-breakfix", NodeTransitionRoutedToBreakfix, PhaseMNST, &failed},
		// a delivery from another phase to the same binding shares the row
		{"dcn-failed-breakfix-snst", NodeTransitionRoutedToBreakfix, PhaseSNST, &failed},
		{"dcn-triage", NodeTransitionRoutedToBreakfix, PhaseMNST, &triage},
		{"dcn-released", NodeTransitionMovedToHealthy, PhaseWLST, nil},
		// a finish-in-place completion names the testing role's reservation, which is no handoff
		{"dcn-in-place", NodeTransitionMovedToHealthy, PhaseWLST, &screening},
		// a release delivery of a type no release role takes is no handoff either
		{"dcn-unbound-routing", NodeTransitionRoutedToBreakfix, PhaseMNST, nil},
	} {
		applyTransitionForTest(t, ctxA, pool,
			handoffTransitionArgs(runA.ID, c.nodeID, c.transitionType, c.phase, c.toReservation),
			baseStateArgs(c.nodeID, c.phase, PhaseStatusFailed, PhaseNone),
		)
	}
	// routed to failed, then completed: only the last transition counts, and
	// it shares the release row with a delivery from another phase
	applyTransitionForTest(t, ctxA, pool,
		handoffTransitionArgs(runA.ID, "dcn-moved-on", NodeTransitionRoutedToUnhealthy, PhaseSNST, &failed),
		baseStateArgs("dcn-moved-on", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)
	applyTransitionForTest(t, ctxA, pool,
		handoffTransitionArgs(runA.ID, "dcn-moved-on", NodeTransitionMovedToHealthy, PhaseMRST, nil),
		baseStateArgs("dcn-moved-on", PhaseMRST, PhaseStatusPassed, PhaseNone),
	)
	// another pipeline in the tenant, and another tenant, never count
	applyTransitionForTest(t, ctxA, pool,
		handoffTransitionArgs(runOtherScope.ID, "dcn-other-pipeline", NodeTransitionRoutedToUnhealthy, PhaseSNST, &failed),
		baseStateArgs("dcn-other-pipeline", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)
	runB := createPipelineRun(t, ctxB, pool, tenantB, "handoff-join-b")
	applyTransitionForTest(t, ctxB, pool,
		handoffTransitionArgs(runB.ID, "dcn-other-tenant", NodeTransitionRoutedToUnhealthy, PhaseSNST, &failed),
		baseStateArgs("dcn-other-tenant", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)

	info, err := GetHandoffStateInfo(ctxA, pool, GetHandoffStateInfoArgs{
		Scope:              testPipelineScope(),
		Bindings:           []string{failed, triage},
		ReleaseTransitions: []NodeTransitionType{NodeTransitionMovedToHealthy},
		Placement:          uncheckedPlacement,
	})
	if err != nil {
		t.Fatalf("GetHandoffStateInfo: %v", err)
	}
	got := handoffStateHostnamesByKey(info)
	want := map[string][]string{
		handoffKey(NodeTransitionRoutedToUnhealthy, failed): {"dcn-failed-unhealthy-host"},
		handoffKey(NodeTransitionRoutedToBreakfix, failed):  {"dcn-failed-breakfix-host", "dcn-failed-breakfix-snst-host"},
		handoffKey(NodeTransitionRoutedToBreakfix, triage):  {"dcn-triage-host"},
		handoffKey(NodeTransitionMovedToHealthy, ""):        {"dcn-moved-on-host", "dcn-released-host"},
	}
	if !reflect.DeepEqual(got, want) || len(info) != len(want) {
		t.Fatalf("handoff rows = %+v, want one row per transition and binding with hostnames %v", info, want)
	}
}

// Under a checked placement a bound handoff's node that has left the reservation
// drops out; a release delivery has no placement to check and stays
func TestGetHandoffStateInfoVerifiesPlacement(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenant := uuid.New()
	ctx := ctxWithTenant(t, tenant)
	run := createPipelineRun(t, ctx, pool, tenant, "handoff-verify")
	placed := stubPlaced{}
	failed := "failed_reservation"

	for _, c := range []struct {
		nodeID         string
		transitionType NodeTransitionType
		toReservation  *string
	}{
		{"dcn-placed", NodeTransitionRoutedToUnhealthy, &failed},
		{"dcn-left", NodeTransitionRoutedToUnhealthy, &failed},
		{"dcn-released", NodeTransitionMovedToHealthy, nil},
	} {
		applyTransitionForTest(t, ctx, pool,
			handoffTransitionArgs(run.ID, c.nodeID, c.transitionType, PhaseSNST, c.toReservation),
			baseStateArgs(c.nodeID, PhaseSNST, PhaseStatusFailed, PhaseNone),
		)
	}
	placed["dcn-placed-host"] = failed
	placed["dcn-left-host"] = "some_other_reservation"

	info, err := GetHandoffStateInfo(ctx, pool, GetHandoffStateInfoArgs{
		Scope:              testPipelineScope(),
		Bindings:           []string{failed},
		ReleaseTransitions: []NodeTransitionType{NodeTransitionMovedToHealthy},
		FailureBindings:    []string{failed},
		Placement:          testPlacement(placed),
	})
	if err != nil {
		t.Fatalf("GetHandoffStateInfo: %v", err)
	}
	got := handoffStateHostnamesByKey(info)
	want := map[string][]string{
		handoffKey(NodeTransitionRoutedToUnhealthy, failed): {"dcn-placed-host"},
		handoffKey(NodeTransitionMovedToHealthy, ""):        {"dcn-released-host"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("handoff hostnames = %v, want %v", got, want)
	}
}

// Under a checked placement a node routed to the failed role keeps counting there
// after the destination's owner moves it into the holding role's reservation;
// a node in no failure binding drops, and a graduated node still checks only
// its own reservation
func TestGetHandoffStateInfoCountsFailureRoutesAcrossFailureBindings(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenant := uuid.New()
	ctx := ctxWithTenant(t, tenant)
	run := createPipelineRun(t, ctx, pool, tenant, "handoff-failure-bindings")
	placed := stubPlaced{}
	failed, holding, healthy := "failed_reservation", "holding_reservation", "healthy_reservation"

	for _, c := range []struct {
		nodeID         string
		transitionType NodeTransitionType
		toReservation  *string
	}{
		{"dcn-in-failed", NodeTransitionRoutedToBreakfix, &failed},
		{"dcn-in-holding", NodeTransitionRoutedToBreakfix, &failed},
		{"dcn-in-neither", NodeTransitionRoutedToBreakfix, &failed},
		{"dcn-graduated-in-holding", NodeTransitionMovedToHealthy, &healthy},
	} {
		applyTransitionForTest(t, ctx, pool,
			handoffTransitionArgs(run.ID, c.nodeID, c.transitionType, PhaseSNST, c.toReservation),
			baseStateArgs(c.nodeID, PhaseSNST, PhaseStatusFailed, PhaseNone),
		)
	}
	placed["dcn-in-failed-host"] = failed
	placed["dcn-in-holding-host"] = holding
	placed["dcn-in-neither-host"] = "some_other_reservation"
	placed["dcn-graduated-in-holding-host"] = holding

	info, err := GetHandoffStateInfo(ctx, pool, GetHandoffStateInfoArgs{
		Scope:           testPipelineScope(),
		Bindings:        []string{failed, healthy},
		FailureBindings: []string{holding, failed},
		Placement:       testPlacement(placed),
	})
	if err != nil {
		t.Fatalf("GetHandoffStateInfo: %v", err)
	}
	want := map[string][]string{
		handoffKey(NodeTransitionRoutedToBreakfix, failed): {"dcn-in-failed-host", "dcn-in-holding-host"},
	}
	if got := handoffStateHostnamesByKey(info); !reflect.DeepEqual(got, want) {
		t.Fatalf("handoff hostnames = %v, want %v", got, want)
	}
}

// A graduation role and a failure role may share one binding, so the binding
// alone cannot say a delivery was a failure: under a checked placement a node that
// graduated into the shared binding and moved on to another failure binding
// drops, while a node routed to breakfix there keeps counting
func TestGetHandoffStateInfoKeepsOnlyFailureDeliveriesAcrossFailureBindings(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenant := uuid.New()
	ctx := ctxWithTenant(t, tenant)
	run := createPipelineRun(t, ctx, pool, tenant, "handoff-shared-binding")
	placed := stubPlaced{}
	shared, holding := "shared_reservation", "holding_reservation"

	for _, c := range []struct {
		nodeID         string
		transitionType NodeTransitionType
	}{
		{"dcn-graduated-moved", NodeTransitionMovedToHealthy},
		{"dcn-graduated-placed", NodeTransitionMovedToHealthy},
		{"dcn-routed-moved", NodeTransitionRoutedToBreakfix},
	} {
		applyTransitionForTest(t, ctx, pool,
			handoffTransitionArgs(run.ID, c.nodeID, c.transitionType, PhaseSNST, &shared),
			baseStateArgs(c.nodeID, PhaseSNST, PhaseStatusFailed, PhaseNone),
		)
	}
	placed["dcn-graduated-moved-host"] = holding
	placed["dcn-graduated-placed-host"] = shared
	placed["dcn-routed-moved-host"] = holding

	info, err := GetHandoffStateInfo(ctx, pool, GetHandoffStateInfoArgs{
		Scope:           testPipelineScope(),
		Bindings:        []string{shared},
		FailureBindings: []string{shared, holding},
		Placement:       testPlacement(placed),
	})
	if err != nil {
		t.Fatalf("GetHandoffStateInfo: %v", err)
	}
	want := map[string][]string{
		handoffKey(NodeTransitionMovedToHealthy, shared):   {"dcn-graduated-placed-host"},
		handoffKey(NodeTransitionRoutedToBreakfix, shared): {"dcn-routed-moved-host"},
	}
	if got := handoffStateHostnamesByKey(info); !reflect.DeepEqual(got, want) {
		t.Fatalf("handoff hostnames = %v, want %v", got, want)
	}
}

// A placement missing what it reads refuses instead of reading every node as gone, in every
// read that builds the shared placement clause: no predicate at all is refused rather than read
// as unchecked, the predicate's own refusal is honored, and a predicate argument that would
// rebind one of the read's own is refused
func TestPlacementRefusesACheckMissingItsInput(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	colliding := testPlacement(stubPlaced{})
	colliding.Predicate = collidingPlaced{colliding.Predicate}
	for name, placement := range map[string]Placement{
		"no predicate":                     {},
		"a predicate refusing its input":   {Predicate: stubPlaced{}},
		"an argument the read already has": colliding,
	} {
		placement := placement
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := GetPhaseActivityInfo(ctx, pool, testPipelineScope(), placement); err == nil {
				t.Error("GetPhaseActivityInfo accepted the placement")
			}
			if _, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{Scope: testPipelineScope(), Now: time.Now(), Placement: placement, EntryPhase: PhaseSNST}); err == nil {
				t.Error("GetPipelineOverviewStats accepted the placement")
			}
			if _, err := GetHandoffStateInfo(ctx, pool, GetHandoffStateInfoArgs{Scope: testPipelineScope(), Bindings: []string{"failed_reservation"}, Placement: placement}); err == nil {
				t.Error("GetHandoffStateInfo accepted the placement")
			}
		})
	}
	if _, err := GetPhaseActivityInfo(ctx, pool, testPipelineScope(), Placement{}); !errors.Is(err, ErrPlacementUnset) {
		t.Errorf("unset placement error = %v, want ErrPlacementUnset", err)
	}
}

// collidingPlaced binds an argument every read already binds
type collidingPlaced struct{ PlacedPredicate }

func (collidingPlaced) Args() map[string]any { return map[string]any{"tenant_uuid": uuid.Nil} }

func TestGetHandoffStateInfoReturnsEmptyWithoutHandoffs(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())

	info, err := GetHandoffStateInfo(ctx, pool, GetHandoffStateInfoArgs{Scope: testPipelineScope(), Placement: uncheckedPlacement})
	if err != nil {
		t.Fatalf("GetHandoffStateInfo: %v", err)
	}
	if len(info) != 0 {
		t.Fatalf("handoff state info = %d entries, want empty without handoffs", len(info))
	}
}

func TestGetPipelineOverviewStats_Empty(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	if stats.InPipelineCount != 0 {
		t.Errorf("InPipelineCount = %d, want 0", stats.InPipelineCount)
	}
	if stats.ThroughputRate != 0 {
		t.Errorf("ThroughputRate = %f, want 0", stats.ThroughputRate)
	}
	if stats.FailureRate != 0 {
		t.Errorf("FailureRate = %f, want 0", stats.FailureRate)
	}
	if stats.BreakfixCount != 0 {
		t.Errorf("BreakfixCount = %d, want 0", stats.BreakfixCount)
	}
	if stats.UnhealthyCount != 0 {
		t.Errorf("UnhealthyCount = %d, want 0", stats.UnhealthyCount)
	}
}

func TestGetPipelineOverviewStats_CountsTransitions(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview")

	// ApplyNodeTransition uses NOW() for created_at. Pass a future Now so all
	// just-inserted rows fall within both the short and long windows.
	queryNow := time.Now().UTC().Add(time.Hour)

	// 2 nodes moved to healthy
	for _, id := range []string{"dcn-healthy-1", "dcn-healthy-2"} {
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, id, NodeTransitionMovedToHealthy, PhaseNone),
			baseStateArgs(id, PhaseNone, PhaseStatusPassed, PhaseNone),
		)
	}
	// 1 node routed to breakfix — next_step = PhaseNone means it left the pipeline
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-breakfix-1", NodeTransitionRoutedToBreakfix, PhaseSNST),
		baseStateArgs("dcn-breakfix-1", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)
	// 1 node routed to unhealthy — same
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-unhealthy-1", NodeTransitionRoutedToUnhealthy, PhaseSNST),
		baseStateArgs("dcn-unhealthy-1", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)
	// 1 node still in pipeline (in progress)
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-running-1", NodeTransitionPhaseStarted, PhaseSNST),
		baseStateArgs("dcn-running-1", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	)
	registerNodeForTest(t, pool, tenantUUID, "dcn-running-1", "dcn-running-1-host")

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        queryNow,
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	if stats.InPipelineCount != 1 {
		t.Errorf("InPipelineCount = %d, want 1", stats.InPipelineCount)
	}
	if stats.InPipelineRunning != 1 {
		t.Errorf("InPipelineRunning = %d, want 1", stats.InPipelineRunning)
	}
	if stats.BreakfixCount != 1 {
		t.Errorf("BreakfixCount = %d, want 1", stats.BreakfixCount)
	}
	if stats.UnhealthyCount != 1 {
		t.Errorf("UnhealthyCount = %d, want 1", stats.UnhealthyCount)
	}
	// 2 nodes completed within the short window (1 day divisor) → 2.0/day
	if stats.ThroughputRate != 2.0 {
		t.Errorf("ThroughputRate = %f, want 2.0", stats.ThroughputRate)
	}
	// 1 unhealthy out of 3 final outcomes (2 healthy + 1 unhealthy); breakfix excluded.
	wantFailureRate := 1.0 / 3.0
	if stats.FailureRate != wantFailureRate {
		t.Errorf("FailureRate = %f, want %f", stats.FailureRate, wantFailureRate)
	}
}

// Cycle time starts at the pipeline's first phase, whatever the spec names it:
// a node that started "P1" an hour before completing measures an hour from P1,
// and nothing from a phase it never ran
func TestGetPipelineOverviewStats_CycleTimeStartsAtTheEntryPhase(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-entry-phase")
	const entryPhase PhaseType = "P1"

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-done", NodeTransitionPhaseStarted, entryPhase),
		baseStateArgs("dcn-done", entryPhase, PhaseStatusInProgress, entryPhase),
	)
	if _, err := pool.Exec(ctx, `
		UPDATE screentest_pipeline_node_transitions SET created_at = created_at - interval '1 hour'
		WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = 'dcn-done'`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID}); err != nil {
		t.Fatal(err)
	}
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-done", NodeTransitionMovedToHealthy, entryPhase),
		baseStateArgs("dcn-done", entryPhase, PhaseStatusPassed, PhaseNone),
	)

	stats := func(entry PhaseType) *PipelineOverviewStats {
		t.Helper()
		got, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
			Scope: testPipelineScope(), EntryPhase: entry, Now: time.Now().UTC().Add(time.Hour), Placement: uncheckedPlacement,
		})
		if err != nil {
			t.Fatalf("GetPipelineOverviewStats: %v", err)
		}
		return got
	}
	if got := stats(entryPhase).AvgCycleSeconds; got < 3590 || got > 3700 {
		t.Errorf("AvgCycleSeconds from %s = %f, want about an hour", entryPhase, got)
	}
	if got := stats(PhaseSNST).AvgCycleSeconds; got != 0 {
		t.Errorf("AvgCycleSeconds from SNST = %f, want 0: the node never ran SNST", got)
	}
}

// An overview without an entry phase has nowhere to start cycle time, so it refuses
func TestGetPipelineOverviewStats_RequiresAnEntryPhase(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	if _, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{Scope: testPipelineScope(), Now: time.Now().UTC()}); err == nil {
		t.Fatal("GetPipelineOverviewStats accepted an empty entry phase")
	}
}

// TestGetPipelineOverviewStats_BreakfixAndUnhealthyCountDistinctNodes proves a node
// re-recorded as ROUTED_TO_UNHEALTHY/ROUTED_TO_BREAKFIX across multiple pipeline runs (ticks)
// within the same window counts once, not once per transition row -- the "SENT TO
// UNHEALTHY"/"SENT TO BREAKFIX" tiles read "N nodes", not "N events".
func TestGetPipelineOverviewStats_BreakfixAndUnhealthyCountDistinctNodes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)

	queryNow := time.Now().UTC().Add(time.Hour)

	// Same node, three separate ticks (each its own pipeline_run_id) all routing it to
	// unhealthy within the window -- e.g. a recorder re-asserting an unchanged condition.
	for _, suffix := range []string{"tick1", "tick2", "tick3"} {
		run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-dedup-unhealthy-"+suffix)
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, "dcn-flapping-unhealthy", NodeTransitionRoutedToUnhealthy, PhaseSNST),
			baseStateArgs("dcn-flapping-unhealthy", PhaseSNST, PhaseStatusFailed, PhaseNone),
		)
	}
	// Same for breakfix, two ticks.
	for _, suffix := range []string{"tick1", "tick2"} {
		run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-dedup-breakfix-"+suffix)
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, "dcn-flapping-breakfix", NodeTransitionRoutedToBreakfix, PhaseSNST),
			baseStateArgs("dcn-flapping-breakfix", PhaseSNST, PhaseStatusFailed, PhaseNone),
		)
	}
	// One real completion, so FailureRate's denominator isn't zero -- with no completions the
	// ratio is 1.0 whether the numerator is deduped or not, which wouldn't catch a regression.
	runHealthy := createPipelineRun(t, ctx, pool, tenantUUID, "overview-dedup-healthy")
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(runHealthy.ID, "dcn-completed", NodeTransitionMovedToHealthy, PhaseNone),
		baseStateArgs("dcn-completed", PhaseNone, PhaseStatusPassed, PhaseNone),
	)

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        queryNow,
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	if stats.UnhealthyCount != 1 {
		t.Errorf("UnhealthyCount = %d, want 1 (one distinct node despite 3 transition rows)", stats.UnhealthyCount)
	}
	if stats.BreakfixCount != 1 {
		t.Errorf("BreakfixCount = %d, want 1 (one distinct node despite 2 transition rows)", stats.BreakfixCount)
	}
	if stats.BreakfixAvg != 1.0/7.0 {
		t.Errorf("BreakfixAvg = %f, want %f (long-window breakfix count is also distinct-node)", stats.BreakfixAvg, 1.0/7.0)
	}
	// 1 distinct unhealthy node / (1 completed + 1 distinct unhealthy) = 0.5. If UnhealthyCount
	// weren't deduped this would read 0.75 (3 raw rows / (1 + 3)) instead.
	if stats.FailureRate != 0.5 {
		t.Errorf("FailureRate = %f, want 0.5 (unhealthy side of the ratio must use the same distinct-node count as UnhealthyCount)", stats.FailureRate)
	}
}

func TestGetPipelineOverviewStats_FailureRateExcludesBreakfix(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-failure-rate")

	queryNow := time.Now().UTC().Add(time.Hour)

	// Only a breakfix routing, no final outcomes yet — failure rate should be 0, not NaN.
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-breakfix-only-1", NodeTransitionRoutedToBreakfix, PhaseSNST),
		baseStateArgs("dcn-breakfix-only-1", PhaseSNST, PhaseStatusFailed, PhaseNone),
	)

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        queryNow,
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	if stats.FailureRate != 0 {
		t.Errorf("FailureRate = %f, want 0 (no final outcomes yet)", stats.FailureRate)
	}
}

// A node with an unresolved hostname doesn't appear on the pipeline graph
// (GetPhaseActivityInfo filters it out), so it shouldn't count toward IN PIPELINE either.
func TestGetPipelineOverviewStats_ExcludesNilHostname(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-nil-hostname")

	stateArgs := baseStateArgs("dcn-no-hostname", PhaseSNST, PhaseStatusInProgress, PhaseSNST)
	stateArgs.Hostname = nil
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-no-hostname", NodeTransitionPhaseStarted, PhaseSNST),
		stateArgs,
	)

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	if stats.InPipelineCount != 0 {
		t.Errorf("InPipelineCount = %d, want 0 (node has no resolved hostname)", stats.InPipelineCount)
	}
	if stats.InPipelineRunning != 0 {
		t.Errorf("InPipelineRunning = %d, want 0 (node has no resolved hostname)", stats.InPipelineRunning)
	}
}

// TestGetPipelineOverviewStats_ReservationsExcludeDriftedNodes: with reservations supplied,
// a node the projection still counts in-pipeline but that left its reservation must not
// inflate InPipelineCount/InPipelineRunning -- the same reconciliation GetPhaseActivityInfo
// applies, applied here too.
func TestGetPipelineOverviewStats_ReservationsExcludeDriftedNodes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-reservations")
	placed := stubPlaced{}

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-live", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-live", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	placed["dcn-live-host"] = testSNSTMNSTPhaseReservation
	registerNodeForTest(t, pool, tenantUUID, "dcn-live", "dcn-live-host")

	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-running-live", NodeTransitionPhaseStarted, PhaseMRST),
		baseStateArgs("dcn-running-live", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
	)
	placed["dcn-running-live-host"] = testMRSTWLSTPhaseReservation
	registerNodeForTest(t, pool, tenantUUID, "dcn-running-live", "dcn-running-live-host")

	// Never placed -> drifted. Must not count toward either stat.
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-drifted", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-drifted", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	registerNodeForTest(t, pool, tenantUUID, "dcn-drifted", "dcn-drifted-host")
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-running-drifted", NodeTransitionPhaseStarted, PhaseMRST),
		baseStateArgs("dcn-running-drifted", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
	)
	registerNodeForTest(t, pool, tenantUUID, "dcn-running-drifted", "dcn-running-drifted-host")

	unverified, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats (unverified): %v", err)
	}
	if unverified.InPipelineCount != 4 {
		t.Errorf("unverified InPipelineCount = %d, want 4 (no placement check)", unverified.InPipelineCount)
	}
	if unverified.MissingCount != 0 {
		t.Errorf("unverified MissingCount = %d, want 0 (nothing to check against)", unverified.MissingCount)
	}

	verified, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Now:        time.Now().UTC(),
		Placement:  testPlacement(placed),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats (verified): %v", err)
	}
	if verified.InPipelineCount != 2 {
		t.Errorf("verified InPipelineCount = %d, want 2 (drifted nodes excluded)", verified.InPipelineCount)
	}
	if verified.InPipelineRunning != 1 {
		t.Errorf("verified InPipelineRunning = %d, want 1 (drifted running node excluded)", verified.InPipelineRunning)
	}
	if verified.MissingCount != 2 {
		t.Errorf("verified MissingCount = %d, want 2 (dcn-drifted, dcn-running-drifted)", verified.MissingCount)
	}
}

// TestGetPipelineOverviewStats_ExcludesDecommissionedNodes: a node that leaves the cluster for
// good never produces another transition, so its node_state row would otherwise sit at its last
// phase forever -- worst for MissingCount, which (unlike breakfix/unhealthy) has no time window
// to age it out. InPipelineCount/MissingCount must both exclude it once it's no longer known to
// the node registry, the same way the per-node hostname lists already do.
func TestGetPipelineOverviewStats_ExcludesDecommissionedNodes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-decommissioned")
	placed := stubPlaced{}

	// Still in the cluster -> counts.
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-current", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-current", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	registerNodeForTest(t, pool, tenantUUID, "dcn-current", "dcn-current-host")

	// Never registered, backdated past the activity window, and on its own domain (not the
	// shared "domain-a" every other node in this file uses) so dcn-current's activity doesn't
	// revive it through the domain-activity signal -- node_live only ages a node out once all
	// three signals go stale.
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-gone", NodeTransitionMovedToNextPhaseReservation, PhaseMNST),
		baseStateArgs("dcn-gone", PhaseMNST, PhaseStatusDiscovered, PhaseMNST),
	)
	if _, err := pool.Exec(ctx, `
		UPDATE screentest_pipeline_node_transitions SET created_at = NOW() - INTERVAL '30 days', domain_name = 'domain-gone'
		WHERE tenant_uuid = $1 AND datacenter_node_id = 'dcn-gone'
	`, tenantUUID); err != nil {
		t.Fatalf("back-date dcn-gone transition: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE screentest_pipeline_node_state SET last_transition_at = NOW() - INTERVAL '30 days', domain_name = 'domain-gone'
		WHERE tenant_uuid = $1 AND datacenter_node_id = 'dcn-gone'
	`, tenantUUID); err != nil {
		t.Fatalf("back-date dcn-gone state: %v", err)
	}

	unverified, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats (unverified): %v", err)
	}
	if unverified.InPipelineCount != 1 {
		t.Errorf("unverified InPipelineCount = %d, want 1 (dcn-gone excluded, not node-live)", unverified.InPipelineCount)
	}

	verified, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Now:        time.Now().UTC(),
		Placement:  testPlacement(placed),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats (verified): %v", err)
	}
	if verified.InPipelineCount != 0 {
		t.Errorf("verified InPipelineCount = %d, want 0 (dcn-current never placed in a reservation)", verified.InPipelineCount)
	}
	if verified.MissingCount != 1 {
		t.Errorf("verified MissingCount = %d, want 1 (dcn-current only -- dcn-gone excluded, not node-live)", verified.MissingCount)
	}
}

func TestGetPipelineOverviewStats_OldTransitionsExcluded(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-old")

	// Insert a node that completed now, then back-date it to 30 days ago so it
	// falls outside both windows. ApplyNodeTransition has no created_at param,
	// so we UPDATE after the fact.
	applyTransitionForTest(t, ctx, pool,
		baseTransitionArgs(run.ID, "dcn-old-1", NodeTransitionMovedToHealthy, PhaseNone),
		baseStateArgs("dcn-old-1", PhaseNone, PhaseStatusPassed, PhaseNone),
	)
	if _, err := pool.Exec(ctx, `
		UPDATE screentest_pipeline_node_transitions
		SET created_at = NOW() - INTERVAL '30 days'
		WHERE tenant_uuid = $1 AND datacenter_node_id = 'dcn-old-1'
	`, tenantUUID); err != nil {
		t.Fatalf("back-date transition: %v", err)
	}

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	if stats.ThroughputRate != 0 {
		t.Errorf("ThroughputRate = %f, want 0 (transition outside both windows should be excluded)", stats.ThroughputRate)
	}
}

// P95 must catch a stuck node that a mean over the same set would mostly hide.
func TestGetPipelineOverviewStats_P95CycleSeconds(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "overview-p95")

	// Cycle seconds for 5 nodes: four normal, one stuck outlier.
	cycleSecondsByNode := map[string]float64{
		"dcn-cycle-1": 1000,
		"dcn-cycle-2": 2000,
		"dcn-cycle-3": 3000,
		"dcn-cycle-4": 4000,
		"dcn-cycle-5": 100000,
	}
	for nodeID, secs := range cycleSecondsByNode {
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
			baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		)
		applyTransitionForTest(t, ctx, pool,
			baseTransitionArgs(run.ID, nodeID, NodeTransitionMovedToHealthy, PhaseNone),
			baseStateArgs(nodeID, PhaseNone, PhaseStatusPassed, PhaseNone),
		)
		// MOVED_TO_HEALTHY stays recent; PHASE_STARTED(SNST) is back-dated by secs so the
		// pair's gap is exactly the intended cycle time.
		if _, err := pool.Exec(ctx, `
			UPDATE screentest_pipeline_node_transitions
			SET created_at = NOW() - make_interval(secs => $3::double precision) - INTERVAL '1 minute'
			WHERE tenant_uuid = $1 AND datacenter_node_id = $2 AND transition_type = 'PHASE_STARTED'
		`, tenantUUID, nodeID, secs); err != nil {
			t.Fatalf("back-date PHASE_STARTED for %s: %v", nodeID, err)
		}
		if _, err := pool.Exec(ctx, `
			UPDATE screentest_pipeline_node_transitions
			SET created_at = NOW() - INTERVAL '1 minute'
			WHERE tenant_uuid = $1 AND datacenter_node_id = $2 AND transition_type = 'MOVED_TO_HEALTHY'
		`, tenantUUID, nodeID); err != nil {
			t.Fatalf("back-date MOVED_TO_HEALTHY for %s: %v", nodeID, err)
		}
	}

	stats, err := GetPipelineOverviewStats(ctx, pool, GetPipelineOverviewStatsArgs{
		Scope:      testPipelineScope(),
		EntryPhase: PhaseSNST,
		Placement:  uncheckedPlacement,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("GetPipelineOverviewStats: %v", err)
	}
	// PERCENTILE_CONT(0.95) over [1000,2000,3000,4000,100000]: rank = 0.95*4 = 3.8,
	// interpolate between the 4th and 5th values: 4000 + 0.8*(100000-4000) = 80800.
	wantP95 := 80800.0
	if diff := stats.P95CycleSeconds - wantP95; diff > 1 || diff < -1 {
		t.Errorf("P95CycleSeconds = %f, want %f", stats.P95CycleSeconds, wantP95)
	}
	// The mean (22000s) is far below the P95 (80800s) — the stuck node barely moves it.
	if stats.AvgCycleSeconds >= stats.P95CycleSeconds {
		t.Errorf("AvgCycleSeconds = %f should be well below P95CycleSeconds = %f", stats.AvgCycleSeconds, stats.P95CycleSeconds)
	}
}

// -----------------------------------------------------------------------------
// Test helpers
// -----------------------------------------------------------------------------

// ctxWithTenant returns a context with the tenant UUID set so ResolveUUIDFromContext can find it.
func ctxWithTenant(t *testing.T, tenantUUID uuid.UUID) context.Context {
	t.Helper()
	return tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID.String())
}

// shared test identity for pipeline runs; matches what touchless callers will pass in prod
const (
	testPipelineScriptName          = TouchlessPipelineScriptName
	testPipelineEntrypointName      = TouchlessPipelineEntrypointName
	testOtherPipelineScriptName     = "other_screentest_pipeline.star"
	testOtherPipelineEntrypointName = "other_pipeline_main"
)

func testPipelineScope() PipelineScope {
	return PipelineScope{
		ScriptName:     testPipelineScriptName,
		EntrypointName: testPipelineEntrypointName,
	}
}

func testLivePhases() []SpecPhase {
	return []SpecPhase{
		{Name: PhaseSNST, ScopeLevel: ScopeLevelDomain},
		{Name: PhaseMNST, ScopeLevel: ScopeLevelDomain},
		{Name: PhaseMRST, ScopeLevel: ScopeLevelDomain},
		{Name: PhaseWLST, ScopeLevel: ScopeLevelDomain},
	}
}

// registerTestPipeline registers scope the way a tick does, with a spec of
// phases, so the store answers for it as for a ticking pipeline
func registerTestPipeline(t *testing.T, ctx context.Context, pool *pgxpool.Pool, scope PipelineScope, phases []SpecPhase) {
	t.Helper()
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var scriptID uuid.UUID
	if err = pool.QueryRow(ctx, `
		INSERT INTO scripts (tenant_uuid, name, contents) VALUES (@tenant_uuid, @name, @contents) RETURNING id`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "name": scope.ScriptName, "contents": "# " + uuid.NewString()},
	).Scan(&scriptID); err != nil {
		t.Fatal(err)
	}
	if err = RegisterPipeline(ctx, pool, RegisterPipelineArgs{
		Scope: scope, ScriptID: scriptID, Name: scope.EntrypointName,
		Spec: testSpec(t, scope.EntrypointName, phases),
	}); err != nil {
		t.Fatal(err)
	}
}

func testSpec(t *testing.T, name string, phases []SpecPhase) []byte {
	t.Helper()
	rawPhases := make([]any, 0, len(phases))
	suites := map[string]any{}
	for _, phase := range phases {
		// a phase that names no test kind runs a workflow named after it, so
		// the suite still carries the workflow every spec must name
		workflow := phase.TestKind
		if workflow == "" {
			workflow = string(phase.Name)
		}
		script := "test.star"
		if phase.Validator.WorkflowName != "" {
			workflow = phase.Validator.WorkflowName
			script = phase.Validator.ScriptName
		}
		suite := map[string]any{"script_name": script, "workflow_name": workflow}
		if phase.Dispatch {
			suite["invocations"] = []any{map[string]any{"test_entry_point": map[string]any{"reference": string(phase.Name), "test_type": "smoke"}}}
		}
		suites[string(phase.Name)] = suite
		rawPhases = append(rawPhases, map[string]any{"name": string(phase.Name), "grouping": map[string]any{"unit": string(phase.ScopeLevel)}, "suite": string(phase.Name)})
	}
	spec, err := EncodeSpec(map[string]any{"name": name, "suites": suites, "phases": rawPhases})
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func createPipelineRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantUUID uuid.UUID, suffix string) *PipelineRun {
	t.Helper()
	return createPipelineRunWithIdentity(t, ctx, pool, tenantUUID, suffix, testPipelineScriptName, testPipelineEntrypointName)
}

func createPipelineRunWithIdentity(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantUUID uuid.UUID, suffix, scriptName, entrypointName string) *PipelineRun {
	t.Helper()
	scriptWorkflowRunID := insertScriptWorkflowRun(t, ctx, pool, tenantUUID, suffix)
	run, err := GetOrCreatePipelineRun(ctx, pool, GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: scriptWorkflowRunID,
		Scope: PipelineScope{
			ScriptName:     scriptName,
			EntrypointName: entrypointName,
		},
	})
	if err != nil {
		t.Fatalf("GetOrCreatePipelineRun: %v", err)
	}
	return run
}

func applyTransitionForTest(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transitionArgs NodeTransitionArgs, stateArgs NodeStateArgs) {
	t.Helper()
	if _, _, err := ApplyNodeTransition(ctx, pool, transitionArgs, stateArgs); err != nil {
		t.Fatalf("ApplyNodeTransition: %v", err)
	}
}

func phaseActivityInfoByPhase(info []PhaseActivityInfo) map[PhaseType]PhaseActivityInfo {
	byPhase := make(map[PhaseType]PhaseActivityInfo, len(info))
	for _, entry := range info {
		byPhase[entry.Phase] = entry
	}
	return byPhase
}

// handoffStateHostnamesByKey keys each row by its transition and recorded
// reservation, empty for a release
func handoffStateHostnamesByKey(info []HandoffStateInfo) map[string][]string {
	byKey := make(map[string][]string, len(info))
	for _, entry := range info {
		key := handoffKey(entry.TransitionType, entry.ToReservation)
		byKey[key] = append(byKey[key], entry.Hostnames...)
	}
	return byKey
}

// handoffKey names a handoff row by what it groups on
func handoffKey(transition NodeTransitionType, binding string) string {
	return fmt.Sprintf("%s %q", transition, binding)
}

func assertPhaseActivityInfo(t *testing.T, got map[PhaseType]PhaseActivityInfo, phase PhaseType, ready, running, failed, errored, skipped []string) {
	t.Helper()
	info, ok := got[phase]
	if !ok {
		t.Fatalf("missing phase activity info for phase %s", phase)
	}
	assertNodeIDs(t, string(phase)+" ready", info.ReadyHostnames, ready)
	assertNodeIDs(t, string(phase)+" running", info.RunningHostnames, running)
	assertNodeIDs(t, string(phase)+" failed", info.FailedHostnames, failed)
	assertNodeIDs(t, string(phase)+" errored", info.ErroredHostnames, errored)
	assertNodeIDs(t, string(phase)+" skipped", info.SkippedHostnames, skipped)
}

func assertNodeIDs(t *testing.T, label string, got, want []string) {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	if len(got) != len(want) {
		t.Fatalf("%s node count = %d, want %d (got %v, want %v)", label, len(got), len(want), got, want)
	}
	for i, id := range want {
		if got[i] != id {
			t.Fatalf("%s node[%d] = %q, want %q", label, i, got[i], id)
		}
	}
}

func insertScriptWorkflowRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantUUID uuid.UUID, suffix string) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO script_workflow_runs (
			tenant_uuid, workflow_id, run_id, script_name, script_sha256,
			started_at, status, indexed_by_version
		)
		VALUES (@tenant_uuid, @workflow_id, @run_id, 'touchless_pipeline.star', 'sha', NOW(), 'COMPLETED', 1)
		RETURNING id
	`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"workflow_id": "wf-" + suffix,
		"run_id":      "run-" + suffix,
	}).Scan(&id)
	if err != nil {
		t.Fatalf("insert script_workflow_runs: %v", err)
	}
	return id
}

func baseTransitionArgs(pipelineRunID int64, nodeID string, transitionType NodeTransitionType, phase PhaseType) NodeTransitionArgs {
	hostname := nodeID + "-host"
	domainName := "domain-a"
	fromReservation := "from-reservation"
	toReservation := "to-reservation"
	testWorkflowName := "test-workflow"
	orchestrationID := "orchestration-1"
	reason := "reason"
	return NodeTransitionArgs{
		PipelineRunID:             pipelineRunID,
		DatacenterNodeID:          nodeID,
		Hostname:                  &hostname,
		DomainName:                &domainName,
		TransitionType:            transitionType,
		FromReservation:           &fromReservation,
		ToReservation:             &toReservation,
		Phase:                     phase,
		TestWorkflowName:          &testWorkflowName,
		ScreentestOrchestrationID: &orchestrationID,
		ReasonCode:                ReasonCodeNone,
		Reason:                    &reason,
	}
}

func baseStateArgs(nodeID string, currentPhase PhaseType, phaseStatus PhaseStatusType, nextStep PhaseType) NodeStateArgs {
	hostname := nodeID + "-host"
	domainName := "domain-a"
	testWorkflowName := "test-workflow"
	orchestrationID := "orchestration-1"
	return NodeStateArgs{
		DatacenterNodeID:                 nodeID,
		Hostname:                         &hostname,
		DomainName:                       &domainName,
		CurrentPhase:                     currentPhase,
		CurrentPhaseStatus:               phaseStatus,
		CurrentTestWorkflowName:          &testWorkflowName,
		CurrentScreentestOrchestrationID: &orchestrationID,
		NextStep:                         nextStep,
	}
}

// registerNodeForTest inserts a datacenter_nodes row so the node counts as node_live -- see
// classifiedNodeStatePhaseCTE. hostname follows the baseTransitionArgs/baseStateArgs convention
// (nodeID + "-host") unless the caller already used a different hostname.
func registerNodeForTest(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, datacenterNodeID, hostname string) {
	t.Helper()
	_, err := pool.Exec(t.Context(),
		`INSERT INTO datacenter_nodes (tenant_uuid, datacenter_node_id, cluster_id, hostname)
		 VALUES (@tenant_uuid, @datacenter_node_id, @cluster_id, @hostname)
		 ON CONFLICT DO NOTHING`,
		pgx.NamedArgs{
			"tenant_uuid":        tenantUUID,
			"datacenter_node_id": datacenterNodeID,
			"cluster_id":         testSlurmClusterID,
			"hostname":           hostname,
		},
	)
	if err != nil {
		t.Fatalf("insert datacenter_nodes: %v", err)
	}
}

func countPipelineRuns(t *testing.T, ctx context.Context, pool *pgxpool.Pool, scriptWorkflowRunID int64) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM screentest_pipeline_runs
		WHERE script_workflow_run_id = @script_workflow_run_id
	`, pgx.NamedArgs{"script_workflow_run_id": scriptWorkflowRunID}).Scan(&count); err != nil {
		t.Fatalf("count pipeline runs: %v", err)
	}
	return count
}

func countTransitions(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pipelineRunID int64, nodeID string) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM screentest_pipeline_node_transitions
		WHERE pipeline_run_id = @pipeline_run_id AND datacenter_node_id = @datacenter_node_id
	`, pgx.NamedArgs{
		"pipeline_run_id":    pipelineRunID,
		"datacenter_node_id": nodeID,
	}).Scan(&count); err != nil {
		t.Fatalf("count transitions: %v", err)
	}
	return count
}

func countNodeStates(t *testing.T, ctx context.Context, pool *pgxpool.Pool, nodeID string) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM screentest_pipeline_node_state
		WHERE datacenter_node_id = @datacenter_node_id
	`, pgx.NamedArgs{"datacenter_node_id": nodeID}).Scan(&count); err != nil {
		t.Fatalf("count node states: %v", err)
	}
	return count
}

func forceTransitionTime(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transitionID int64, ts time.Time) {
	t.Helper()
	tag, err := pool.Exec(ctx,
		`UPDATE screentest_pipeline_node_transitions SET created_at = @created_at WHERE id = @id`,
		pgx.NamedArgs{"created_at": ts, "id": transitionID},
	)
	if err != nil {
		t.Fatalf("force transition time: %v", err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("force transition time affected %d rows, want 1", tag.RowsAffected())
	}
}

func forceNodeStateTransitionTime(t *testing.T, ctx context.Context, pool *pgxpool.Pool, nodeID string, ts time.Time) {
	t.Helper()
	tag, err := pool.Exec(ctx,
		`UPDATE screentest_pipeline_node_state SET last_transition_at = @last_transition_at WHERE datacenter_node_id = @datacenter_node_id`,
		pgx.NamedArgs{"last_transition_at": ts, "datacenter_node_id": nodeID},
	)
	if err != nil {
		t.Fatalf("force node state transition time: %v", err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("force node state transition time affected %d rows, want 1", tag.RowsAffected())
	}
}

// testSlurmClusterID fills the node registry's cluster_id; pipeline-side code never references
// it, so a fixed value is enough
const testSlurmClusterID = "test-cluster"

// The next_step fixtures below mirror what the touchless pipeline actually
// writes. Exclusions retain the excluded phase as the next step, and
// record_phase_skipped does the same
// for the phase it will retry — so a fixture that leaves next_step at NONE for
// those transitions tests a row no writer produces.
func TestNodeLastTransitionProdReadiness(t *testing.T) {
	tests := []struct {
		name         string
		transition   NodeTransitionType
		currentPhase PhaseType
		nextStep     PhaseType
		want         ProdReadiness
	}{
		{"graduated to the healthy reservation", NodeTransitionMovedToHealthy, PhaseNone, PhaseNone, ProdReadinessReady},
		{"routed to unhealthy", NodeTransitionRoutedToUnhealthy, PhaseNone, PhaseNone, ProdReadinessNotReady},
		{"routed to breakfix", NodeTransitionRoutedToBreakfix, PhaseMNST, PhaseNone, ProdReadinessNotReady},

		// Exclusion parks the node at the phase it was excluded from: every
		// current caller passes that phase as the next step, so matching phases
		// mean stopped, not advancing.
		{"excluded from the phase it is parked at", NodeTransitionExcluded, PhaseMNST, PhaseMNST, ProdReadinessNotReady},
		{"excluded with no next phase", NodeTransitionExcluded, PhaseMNST, PhaseNone, ProdReadinessNotReady},
		// The column is NOT NULL DEFAULT 'NONE', but the Go zero value is "".
		{"excluded with an unset next step", NodeTransitionExcluded, PhaseMNST, "", ProdReadinessNotReady},
		// No caller does this today; it is the only shape that means advancing.
		{"excluded but moved on to a different phase", NodeTransitionExcluded, PhaseMNST, PhaseWLST, ProdReadinessTesting},

		// The launcher skipped this tick and will retry the same phase.
		{"phase skipped pending retry", NodeTransitionPhaseSkipped, PhaseMNST, PhaseMNST, ProdReadinessTesting},
		{"phase skipped with nowhere to go", NodeTransitionPhaseSkipped, PhaseMNST, PhaseNone, ProdReadinessNotReady},
		// on_phase_canceled clears next_step: terminal for the run.
		{"phase canceled", NodeTransitionPhaseCanceled, PhaseMNST, PhaseNone, ProdReadinessNotReady},

		// Mid-flight nodes are not failures. PHASE_FAILED parks at its phase
		// pending routing and may still be rerun, so it stays testing until a
		// terminal handoff says otherwise.
		{"phase started", NodeTransitionPhaseStarted, PhaseSNST, PhaseSNST, ProdReadinessTesting},
		{"phase passed", NodeTransitionPhasePassed, PhaseMNST, PhaseMRST, ProdReadinessTesting},
		{"phase failed pending routing", NodeTransitionPhaseFailed, PhaseMNST, PhaseMNST, ProdReadinessTesting},
		{"phase errored parked for retry", NodeTransitionPhaseErrored, PhaseMNST, PhaseMNST, ProdReadinessTesting},
		{"moved to the next phase reservation", NodeTransitionMovedToNextPhaseReservation, PhaseMRST, PhaseMRST, ProdReadinessTesting},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NodeLastTransition{
				TransitionType: tt.transition,
				CurrentPhase:   tt.currentPhase,
				NextStep:       tt.nextStep,
			}.ProdReadiness()
			if got != tt.want {
				t.Errorf("ProdReadiness() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The store holds a transition's phases to token well-formedness only: a phase
// the scope's current spec no longer lists is an in-flight older run's, and
// refusing it would strand that run, while a malformed token is still refused
func TestApplyNodeTransitionAcceptsPhaseOutsideTheCurrentSpec(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), []SpecPhase{{Name: PhaseMNST, ScopeLevel: ScopeLevelDomain}})
	run := createPipelineRun(t, ctx, pool, tenantUUID, "phase-outside-current-spec")
	nodeID := "dcn-phase-outside-current-spec"

	transitionArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseMRST)
	stateArgs := baseStateArgs(nodeID, PhaseMRST, PhaseStatusInProgress, PhaseMRST)
	if _, _, err := ApplyNodeTransition(ctx, pool, transitionArgs, stateArgs); err != nil {
		t.Fatalf("ApplyNodeTransition should accept MRST though the current spec lists only MNST: %v", err)
	}

	malformed := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseType("bad-phase"))
	_, _, err := ApplyNodeTransition(ctx, pool, malformed, stateArgs)
	if err == nil || !strings.Contains(err.Error(), "invalid transition.phase") {
		t.Fatalf("error = %v, want the malformed phase token refused", err)
	}
}

// a phase the run's registered spec runs is accepted, though the scope is in no catalog
func TestApplyNodeTransitionAcceptsPhaseRegisteredForTheRunScope(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, PipelineScope{ScriptName: testPipelineScriptName, EntrypointName: "uncataloged_main"},
		[]SpecPhase{{Name: PhaseFastInDomain, ScopeLevel: ScopeLevelDomain}})
	specRun := createPipelineRunWithIdentity(t, ctx, pool, tenantUUID, "cross-scope-phase-accept",
		testPipelineScriptName, "uncataloged_main")
	nodeID := "dcn-cross-scope-phase-accept"

	transitionArgs := baseTransitionArgs(specRun.ID, nodeID, NodeTransitionPhaseStarted, PhaseFastInDomain)
	stateArgs := baseStateArgs(nodeID, PhaseFastInDomain, PhaseStatusInProgress, PhaseFastInDomain)

	if _, _, err := ApplyNodeTransition(ctx, pool, transitionArgs, stateArgs); err != nil {
		t.Fatalf("ApplyNodeTransition should accept FAST_IN_DOMAIN on the spec-scope run: %v", err)
	}
}

// The transitions log accepts writes from any script workflow, so a scope no tick
// has registered still takes well-formed phase tokens
func TestApplyNodeTransitionAcceptsWellFormedPhaseOnUnregisteredScope(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRunWithIdentity(t, ctx, pool, tenantUUID, "unregistered-scope-well-formed",
		testOtherPipelineScriptName, testOtherPipelineEntrypointName)
	nodeID := "dcn-unregistered-scope-well-formed"

	transitionArgs := baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST)
	stateArgs := baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST)

	if _, _, err := ApplyNodeTransition(ctx, pool, transitionArgs, stateArgs); err != nil {
		t.Fatalf("ApplyNodeTransition should accept a well-formed phase on an unregistered scope: %v", err)
	}
}

// An override filed with a phase from the wrong scope is rejected, naming the scope --
// the override write path shares the same registry gate the transition apply paths use.
func TestCreatePipelineDomainThresholdOverrideRejectsPhaseFromAnotherScope(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b086",
		Phases:         []PhaseType{PhaseFastInDomain},
		MinNodes:       15,
		OverrideReason: "wrong scope phase check",
		CreatedAt:      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
	})
	if err == nil {
		t.Fatal("CreatePipelineDomainThresholdOverride should reject a spec-only phase on a live-scope override")
	}
	if !strings.Contains(err.Error(), string(PhaseFastInDomain)) {
		t.Errorf("error %q should name the rejected phase", err)
	}
	if !strings.Contains(err.Error(), TouchlessPipelineEntrypointName) {
		t.Errorf("error %q should name the scope", err)
	}
}

func TestCreatePipelineDomainThresholdOverrideDerivesScopeLevel(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	created, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b086",
		Phases:         []PhaseType{PhaseMNST},
		MinNodes:       15,
		OverrideReason: "scope level derivation check",
		CreatedAt:      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride: %v", err)
	}
	if len(created.Overrides) != 1 {
		t.Fatalf("created %d overrides, want 1", len(created.Overrides))
	}
	if created.Overrides[0].ScopeLevel != ScopeLevelDomain {
		t.Errorf("scope level = %q, want the spec's %q", created.Overrides[0].ScopeLevel, ScopeLevelDomain)
	}
}

func TestActiveOverrideWithStaleScopeLevelIsDangling(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	created, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b086",
		Phases:         []PhaseType{PhaseMNST},
		MinNodes:       15,
		OverrideReason: "dangling scope level check",
		CreatedAt:      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride: %v", err)
	}

	if _, err = pool.Exec(ctx, `
		UPDATE screentest_pipeline_domain_threshold_overrides
		SET scope_level = 'rack'
		WHERE id = @id
	`, pgx.NamedArgs{"id": created.Overrides[0].ID}); err != nil {
		t.Fatalf("force stale scope_level: %v", err)
	}

	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{
		Scope: testPipelineScope(),
	})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides: %v", err)
	}
	if len(active.Overrides) != 1 || !active.Overrides[0].Dangling {
		t.Fatalf("active overrides = %+v, want exactly one marked Dangling", active.Overrides)
	}
}

// The Starlark binding exposes a "dangling" field on every override result, not
// just GetActive's. MarkUsed and Invalidate must annotate it too, or a script
// reading "dangling" off their results always sees false regardless of the
// row's real state.
func TestMarkUsedAndInvalidateOverridesAlsoMarkDangling(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	created, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b086",
		Phases:         []PhaseType{PhaseMNST, PhaseMRST},
		MinNodes:       15,
		OverrideReason: "dangling propagation check",
		CreatedAt:      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride: %v", err)
	}
	if len(created.Overrides) != 2 {
		t.Fatalf("created %d overrides, want 2", len(created.Overrides))
	}
	markUsedID := created.Overrides[0].ID
	invalidateID := created.Overrides[1].ID

	// Separate domain so InvalidateActivePipelineDomainThresholdOverridesForDomains
	// (which invalidates by domain name, not by ID) doesn't also sweep the two rows above.
	createdForDomains, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b087",
		Phases:         []PhaseType{PhaseWLST},
		MinNodes:       15,
		OverrideReason: "dangling propagation check (invalidate-for-domains)",
		CreatedAt:      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride (invalidate-for-domains): %v", err)
	}
	if len(createdForDomains.Overrides) != 1 {
		t.Fatalf("created %d overrides for invalidate-for-domains, want 1", len(createdForDomains.Overrides))
	}
	invalidateForDomainsID := createdForDomains.Overrides[0].ID

	if _, err = pool.Exec(ctx, `
		UPDATE screentest_pipeline_domain_threshold_overrides
		SET scope_level = 'rack'
		WHERE id = ANY(@ids)
	`, pgx.NamedArgs{"ids": []int64{markUsedID, invalidateID, invalidateForDomainsID}}); err != nil {
		t.Fatalf("force stale scope_level: %v", err)
	}

	usedResult, err := MarkPipelineDomainThresholdOverridesUsed(ctx, pool, MarkPipelineDomainThresholdOverridesUsedArgs{
		Scope:       testPipelineScope(),
		OverrideIDs: []int64{markUsedID},
		UsedAt:      time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("MarkPipelineDomainThresholdOverridesUsed: %v", err)
	}
	if len(usedResult.Overrides) != 1 || !usedResult.Overrides[0].Dangling {
		t.Fatalf("mark-used overrides = %+v, want exactly one marked Dangling", usedResult.Overrides)
	}

	invalidateResult, err := InvalidatePipelineDomainThresholdOverrides(ctx, pool, InvalidatePipelineDomainThresholdOverridesArgs{
		Scope:             testPipelineScope(),
		OverrideIDs:       []int64{invalidateID},
		InvalidatedAt:     time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
		InvalidatedReason: "dangling propagation check",
	})
	if err != nil {
		t.Fatalf("InvalidatePipelineDomainThresholdOverrides: %v", err)
	}
	if len(invalidateResult.Overrides) != 1 || !invalidateResult.Overrides[0].Dangling {
		t.Fatalf("invalidate overrides = %+v, want exactly one marked Dangling", invalidateResult.Overrides)
	}

	invalidateForDomainsResult, err := InvalidateActivePipelineDomainThresholdOverridesForDomains(ctx, pool, InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs{
		Scope:             testPipelineScope(),
		DomainNames:       []string{"gpu-rack-b087"},
		InvalidatedAt:     time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
		InvalidatedReason: "dangling propagation check (invalidate-for-domains)",
	})
	if err != nil {
		t.Fatalf("InvalidateActivePipelineDomainThresholdOverridesForDomains: %v", err)
	}
	if len(invalidateForDomainsResult.Overrides) != 1 || !invalidateForDomainsResult.Overrides[0].Dangling {
		t.Fatalf("invalidate-for-domains overrides = %+v, want exactly one marked Dangling", invalidateForDomainsResult.Overrides)
	}
}

// specReads answers the first allowed spec reads and fails every later one
type specReads struct {
	txBeginner
	allowed int
}

func (d *specReads) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.Contains(sql, "screentest_pipeline_specs") {
		if d.allowed == 0 {
			return nil, errors.New("simulated spec read failure")
		}
		d.allowed--
	}
	return d.txBeginner.Query(ctx, sql, args...)
}

// one database for the registry-backed override tests, one tenant per test
func TestThresholdOverridesAgainstTheRegistry(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	for name, test := range map[string]func(*testing.T, *pgxpool.Pool){
		"writers read the spec once before their write":      testOverrideWritersReadTheSpecOnceBeforeTheirWrite,
		"store refuses an unregistered scope":                testStoreRefusesUnregisteredScopeAtOverrideAndFilterSites,
		"reads of an unregistered scope are empty":           testThresholdOverrideReadsOfAnUnregisteredScopeAreEmpty,
		"override filed before registration reads as stored": testThresholdOverrideFiledBeforeRegistrationReadsAsStored,
	} {
		name, test := name, test
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, pool)
		})
	}
}

func testOverrideWritersReadTheSpecOnceBeforeTheirWrite(t *testing.T, pool *pgxpool.Pool) {
	ctx := ctxWithTenant(t, uuid.New())
	scope := testPipelineScope()
	registerTestPipeline(t, ctx, pool, scope, testLivePhases())
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)

	created, err := CreatePipelineDomainThresholdOverride(ctx, &specReads{txBeginner: pool, allowed: 1}, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope: scope, DomainName: "domain-a", Phases: []PhaseType{PhaseMNST, PhaseMRST}, MinNodes: 1, CreatedAt: now,
	})
	if err != nil || len(created.Overrides) != 2 {
		t.Fatalf("create = %+v, %v, want two rows and one spec read", created, err)
	}
	used, err := MarkPipelineDomainThresholdOverridesUsed(ctx, &specReads{txBeginner: pool, allowed: 1}, MarkPipelineDomainThresholdOverridesUsedArgs{
		Scope: scope, OverrideIDs: []int64{created.Overrides[0].ID}, UsedAt: now,
	})
	if err != nil || len(used.Overrides) != 1 {
		t.Fatalf("mark used = %+v, %v, want one row and one spec read", used, err)
	}
	invalidated, err := InvalidatePipelineDomainThresholdOverrides(ctx, &specReads{txBeginner: pool, allowed: 1}, InvalidatePipelineDomainThresholdOverridesArgs{
		Scope: scope, OverrideIDs: []int64{created.Overrides[1].ID}, InvalidatedAt: now, InvalidatedReason: "reason",
	})
	if err != nil || len(invalidated.Overrides) != 1 {
		t.Fatalf("invalidate = %+v, %v, want one row and one spec read", invalidated, err)
	}
	if _, err = CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope: scope, DomainName: "domain-b", Phases: []PhaseType{PhaseMRST}, MinNodes: 1, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	forDomains, err := InvalidateActivePipelineDomainThresholdOverridesForDomains(ctx, &specReads{txBeginner: pool, allowed: 1}, InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs{
		Scope: scope, DomainNames: []string{"domain-b"}, InvalidatedAt: now, InvalidatedReason: "reason",
	})
	if err != nil || len(forDomains.Overrides) != 1 {
		t.Fatalf("invalidate for domains = %+v, %v, want one row and one spec read", forDomains, err)
	}
}

// GetLatestPipelineDomainThresholdOverridesForDomain and GetPipelineDomainThresholdOverride
// (the UI/API read paths, not Starlark-exposed) previously returned rows straight from the
// store with no dangling annotation at all -- a script or page reading "dangling" off either
// result always saw false regardless of the row's real state.
func TestGetLatestAndGetByIDOverridesAlsoMarkDangling(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), testLivePhases())

	created, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope:          testPipelineScope(),
		DomainName:     "gpu-rack-b086",
		Phases:         []PhaseType{PhaseMNST},
		MinNodes:       15,
		OverrideReason: "dangling propagation check",
		CreatedAt:      time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreatePipelineDomainThresholdOverride: %v", err)
	}
	if len(created.Overrides) != 1 {
		t.Fatalf("created %d overrides, want 1", len(created.Overrides))
	}
	overrideID := created.Overrides[0].ID

	if _, err = pool.Exec(ctx, `
		UPDATE screentest_pipeline_domain_threshold_overrides
		SET scope_level = 'rack'
		WHERE id = @id
	`, pgx.NamedArgs{"id": overrideID}); err != nil {
		t.Fatalf("force stale scope_level: %v", err)
	}

	latest, err := GetLatestPipelineDomainThresholdOverridesForDomain(ctx, pool, GetLatestPipelineDomainThresholdOverridesForDomainArgs{
		Scope:      testPipelineScope(),
		DomainName: "gpu-rack-b086",
	})
	if err != nil {
		t.Fatalf("GetLatestPipelineDomainThresholdOverridesForDomain: %v", err)
	}
	if len(latest.Overrides) != 1 || !latest.Overrides[0].Dangling {
		t.Fatalf("latest overrides = %+v, want exactly one marked Dangling", latest.Overrides)
	}

	byID, err := GetPipelineDomainThresholdOverride(ctx, pool, GetPipelineDomainThresholdOverrideArgs{
		Scope:      testPipelineScope(),
		OverrideID: overrideID,
	})
	if err != nil {
		t.Fatalf("GetPipelineDomainThresholdOverride: %v", err)
	}
	if byID == nil || !byID.Dangling {
		t.Fatalf("override by ID = %+v, want marked Dangling", byID)
	}
}

func TestFlipFailedTestPhaseToInProgress(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")

	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		t.Fatalf("tenant: %v", err)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)

	// A node parked FAILED at MRST, and another already IN_PROGRESS at MRST.
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T01", "MRST", "FAILED", "MRST", now)
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T02", "MRST", "IN_PROGRESS", "MRST", now)

	flipped, flipErr := FlipFailedTestPhaseToInProgress(ctx, pool, scope,
		[]string{"test-cluster-topo72001-T01", "test-cluster-topo72001-T02"}, "MRST", now.Add(time.Hour))
	if flipErr != nil {
		t.Fatalf("flip: %v", flipErr)
	}
	// Both nodes end up IN_PROGRESS, so only the returned set distinguishes the node this
	// reset actually moved from the one that was already re-running.
	if want := []string{"test-cluster-topo72001-T01"}; !slices.Equal(flipped, want) {
		t.Fatalf("flipped = %v, want %v", flipped, want)
	}

	s1, getErr := GetNodeState(ctx, pool, "test-cluster-topo72001-T01", scope)
	if getErr != nil {
		t.Fatalf("get T01: %v", getErr)
	}
	if s1.CurrentPhaseStatus != PhaseStatusInProgress {
		t.Fatalf("T01 status = %q, want IN_PROGRESS", s1.CurrentPhaseStatus)
	}
	if s1.CurrentPhase != PhaseMRST || s1.NextStep != PhaseMRST {
		t.Fatalf("T01 phase/next_step changed: phase=%q next=%q", s1.CurrentPhase, s1.NextStep)
	}

	s2, getErr := GetNodeState(ctx, pool, "test-cluster-topo72001-T02", scope)
	if getErr != nil {
		t.Fatalf("get T02: %v", getErr)
	}
	if s2.CurrentPhaseStatus != PhaseStatusInProgress {
		t.Fatalf("T02 status = %q, want IN_PROGRESS (already-in-progress must stay unchanged)", s2.CurrentPhaseStatus)
	}
	if s2.CurrentPhase != PhaseMRST || s2.NextStep != PhaseMRST {
		t.Fatalf("T02 phase/next_step changed: phase=%q next=%q (already-in-progress must stay unchanged)", s2.CurrentPhase, s2.NextStep)
	}
}

func TestResetPipelineTests_HappyPath(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T01", "MRST", "FAILED", "MRST", now)
	seedTestHistory(t, ctx, pool, tenantUUID, "test-cluster-topo72001-T01",
		"example_screen_test.star", "screen_test_multi_rack_screen_test", now)

	_, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMRST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_multi_rack_screen_test"}},
		DomainName:        "topo72001",
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"},
		DatacenterNodeHostnames: map[string]string{
			"test-cluster-topo72001-T01": "test-node-01",
		},
		ResetAt: now.Add(time.Hour), CreatedBy: "tester",
	})
	if err != nil {
		t.Fatalf("reset pipeline test: %v", err)
	}

	// Cutoff written with test target.
	var cnt int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets WHERE test_workflow_name = $1`,
		"screen_test_multi_rack_screen_test").Scan(&cnt); err != nil {
		t.Fatalf("count test-scoped cutoffs: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("expected 1 test-scoped cutoff, got %d", cnt)
	}
	// Projection flipped.
	s, stateErr := GetNodeState(ctx, pool, "test-cluster-topo72001-T01", scope)
	if stateErr != nil {
		t.Fatalf("get node state: %v", stateErr)
	}
	if s.CurrentPhaseStatus != PhaseStatusInProgress {
		t.Fatalf("status = %q, want IN_PROGRESS", s.CurrentPhaseStatus)
	}
}

// the newest reset answers whoever wrote it: an operator reset after the
// return counts
func TestGetPipelineRetestMarks_NewestFromAnyCreator(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	nodeID := "test-cluster-topo72001-T01"
	seedNodeState(t, ctx, pool, tenantUUID, scope, nodeID, "MNST", "FAILED", "MNST", now)
	seedTestHistory(t, ctx, pool, tenantUUID, nodeID, "example_screen_test.star", "screen_test_multi_node_screen_test", now)

	// an older reset, superseded by newer ones
	if _, err := ResetPipelineTests(ctx, pool, "touchless-engine", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMNST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "multi_node_screen_test"}},
		DomainName:              "topo72001",
		DatacenterNodeIDs:       []string{nodeID},
		DatacenterNodeHostnames: map[string]string{nodeID: "test-node-01"},
		ResetAt:                 now.Add(time.Hour), CreatedBy: "touchless-engine",
	}); err != nil {
		t.Fatalf("older pipeline reset: %v", err)
	}
	newestPipelineResetAt := now.Add(2 * time.Hour)
	if _, err := ResetPipelineTests(ctx, pool, "touchless-engine", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMNST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "multi_node_screen_test"}},
		DomainName:              "topo72001",
		DatacenterNodeIDs:       []string{nodeID},
		DatacenterNodeHostnames: map[string]string{nodeID: "test-node-01"},
		ResetAt:                 newestPipelineResetAt, CreatedBy: "touchless-engine",
	}); err != nil {
		t.Fatalf("newest pipeline reset: %v", err)
	}
	// a later operator reset answers too
	if _, err := ResetPipelineTests(ctx, pool, "operator", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMNST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "multi_node_screen_test"}},
		DomainName:              "topo72001",
		DatacenterNodeIDs:       []string{nodeID},
		DatacenterNodeHostnames: map[string]string{nodeID: "test-node-01"},
		ResetAt:                 now.Add(3 * time.Hour), CreatedBy: "operator",
	}); err != nil {
		t.Fatalf("operator reset: %v", err)
	}

	marks, err := GetPipelineRetestMarks(ctx, pool, GetPipelineRetestMarksArgs{
		Scope: scope, Phase: PhaseMNST, DatacenterNodeIDs: []string{nodeID},
	})
	if err != nil {
		t.Fatalf("GetPipelineRetestMarks: %v", err)
	}
	if len(marks) != 1 || marks[0].DatacenterNodeID != nodeID {
		t.Fatalf("marks = %+v, want exactly one, for %s", marks, nodeID)
	}
	if want := now.Add(3 * time.Hour); !marks[0].ResetAt.Equal(want) {
		t.Errorf("reset_at = %v, want the newest reset (%v), the operator's", marks[0].ResetAt, want)
	}
}

// a rack reset takes the same path a domain reset does: the cutoff lands for
// the rack's nodes and the marker names the rack beside the domain
func TestResetPipelineTests_RackScopeNamesTheRack(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	node := "test-cluster-topo72001-T01"
	seedNodeState(t, ctx, pool, tenantUUID, scope, node, "FAST_IN_RACK", "FAILED", "FAST_IN_RACK", now)
	seedTestHistory(t, ctx, pool, tenantUUID, node, "example_screen_test.star", "screen_test_rack_screen_test", now)

	if _, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseFastInRack, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_rack_screen_test"}},
		DomainName:              "topo72001",
		RackName:                "topo72001-r1",
		DatacenterNodeIDs:       []string{node},
		DatacenterNodeHostnames: map[string]string{node: "test-node-01"},
		ResetAt:                 now.Add(time.Hour), CreatedBy: "tester",
	}); err != nil {
		t.Fatalf("reset pipeline test: %v", err)
	}

	var domain, rack string
	if err := pool.QueryRow(ctx, `
		SELECT domain_name, rack_name FROM screentest_pipeline_node_transitions
		WHERE datacenter_node_id = $1 AND transition_type = 'RESET'`, node).Scan(&domain, &rack); err != nil {
		t.Fatalf("read reset marker: %v", err)
	}
	if domain != "topo72001" || rack != "topo72001-r1" {
		t.Errorf("marker domain %q rack %q, want topo72001 / topo72001-r1", domain, rack)
	}
	var cutoffs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets WHERE datacenter_node_id = $1`, node).Scan(&cutoffs); err != nil {
		t.Fatalf("read cutoffs: %v", err)
	}
	if cutoffs != 1 {
		t.Errorf("cutoffs = %d, want one for the rack's node", cutoffs)
	}
}

// TestResetPipelineTests_NormalizesTestWorkflowName: a bare workflow name still gets a cutoff
// matching the prefixed form in history. get_status compares by exact string equality, so an
// unnormalized value would write a row that matches nothing
func TestResetPipelineTests_NormalizesTestWorkflowName(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	nodeID := "test-cluster-topo72001-T01"
	seedNodeState(t, ctx, pool, tenantUUID, scope, nodeID, "MRST", "FAILED", "MRST", now)
	seedTestHistory(t, ctx, pool, tenantUUID, nodeID, "example_screen_test.star", "screen_test_multi_rack_screen_test", now)

	// Note the missing screen_test_ prefix: the binding is no longer the thing that adds it.
	if _, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMRST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "multi_rack_screen_test"}},
		DomainName:              "topo72001",
		DatacenterNodeIDs:       []string{nodeID},
		DatacenterNodeHostnames: map[string]string{nodeID: "test-node-01"},
		ResetAt:                 now.Add(time.Hour), CreatedBy: "tester",
	}); err != nil {
		t.Fatalf("ResetPipelineTests: %v", err)
	}

	var gotWorkflow string
	if err := pool.QueryRow(ctx, `
		SELECT test_workflow_name FROM screentest_pipeline_resets
		WHERE tenant_uuid = $1 AND datacenter_node_id = $2`, tenantUUID, nodeID).Scan(&gotWorkflow); err != nil {
		t.Fatalf("read cutoff: %v", err)
	}
	if gotWorkflow != "screen_test_multi_rack_screen_test" {
		t.Errorf("cutoff test_workflow_name = %q, want the screen_test_ prefixed form", gotWorkflow)
	}
}

func TestResetPipelineTests_FailsWhenTestTargetHasNoHistory(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T01", "MRST", "FAILED", "MRST", now)
	seedTestHistory(t, ctx, pool, tenantUUID, "test-cluster-topo72001-T01",
		"example_screen_test.star", "screen_test_multi_rack_screen_test", now)

	// The node is parked correctly, but the test target is misspelled. A cutoff written for it
	// would match nothing in get_status, so the reset must refuse rather than report success.
	_, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMRST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_multi_rack_screen_tset"}},
		DomainName:        "topo72001",
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"},
		DatacenterNodeHostnames: map[string]string{
			"test-cluster-topo72001-T01": "test-node-01",
		},
		ResetAt: now.Add(time.Hour), CreatedBy: "tester",
	})
	if err == nil {
		t.Fatalf("expected an error for a test target with no history")
	}
	if !strings.Contains(err.Error(), "screen_test_multi_rack_screen_tset") {
		t.Fatalf("error should name the unmatched test target, got: %v", err)
	}
	// The activity relies on this to fail the reset instead of retrying it.
	if !errors.Is(err, ErrResetValidation) {
		t.Fatalf("error should be an ErrResetValidation, got: %v", err)
	}
	var cnt int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets`).Scan(&cnt); err != nil {
		t.Fatalf("count cutoffs: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("expected no cutoff rows after a failed test-target check, got %d", cnt)
	}
}

// a suite-scoped reset checks history under the suite's recorded phase name and writes that
// name on the cutoff, so two suites sharing one validator reset apart
func TestResetPipelineTests_ScopesTheCutoffToTheSuite(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	const nodeID = "test-cluster-topo72001-T01"
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	seedTestHistory(t, ctx, pool, tenantUUID, nodeID, "dispatch_validator.star", "screen_test_dispatch", now)
	if _, err := pool.Exec(ctx, `UPDATE screentest_history SET phase_name = @phase_name WHERE datacenter_node_id = @node_id`,
		pgx.NamedArgs{"phase_name": "gpu_burn", "node_id": nodeID}); err != nil {
		t.Fatalf("record suite phase: %v", err)
	}
	reset := func(suite string) error {
		_, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
			Scope: scope, Phase: PhaseMRST,
			Tests:                   []Validator{{ScriptName: "dispatch_validator.star", WorkflowName: "dispatch", PhaseName: suite}},
			DomainName:              "topo72001",
			DatacenterNodeIDs:       []string{nodeID},
			DatacenterNodeHostnames: map[string]string{nodeID: "test-node-01"},
			ResetAt:                 now.Add(time.Hour), CreatedBy: "tester",
		})
		return err
	}

	// the validator ran, but never under this suite; a cutoff for it would match nothing
	refused := reset("nccl")
	if !errors.Is(refused, ErrResetValidation) || !strings.Contains(refused.Error(), "in suite nccl") {
		t.Fatalf("err = %v, want a validation refusal naming suite nccl", refused)
	}

	if err := reset("gpu_burn"); err != nil {
		t.Fatalf("reset suite gpu_burn: %v", err)
	}
	rows, err := pool.Query(ctx, `SELECT suite_name FROM screentest_pipeline_resets WHERE datacenter_node_id = @node_id`,
		pgx.NamedArgs{"node_id": nodeID})
	if err != nil {
		t.Fatalf("read cutoffs: %v", err)
	}
	suites, err := pgx.CollectRows(rows, pgx.RowTo[*string])
	if err != nil {
		t.Fatalf("collect cutoffs: %v", err)
	}
	if len(suites) != 1 || suites[0] == nil || *suites[0] != "gpu_burn" {
		t.Fatalf("cutoff suites = %v, want one row for gpu_burn", suites)
	}
}

// a node advanced past the reset phase is admitted: the reset predicate is
// status-agnostic, because the cutoff — not the projection's position — is
// what disowns evidence, and a group relaunching a reset test behind a
// shared-role successor legitimately walks advanced peers back. Nothing
// flips (the node is not FAILED or CANCELED at the phase); the cutoff and
// marker still land
func TestResetPipelineTests_AdmitsNodeAdvancedPastPhase(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	// Node has advanced to WLST; the reset targets the MRST test it passed earlier.
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T01", "WLST", "IN_PROGRESS", "WLST", now)
	seedTestHistory(t, ctx, pool, tenantUUID, "test-cluster-topo72001-T01",
		"example_screen_test.star", "screen_test_multi_rack_screen_test", now)

	flipped, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMRST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_multi_rack_screen_test"}},
		DomainName:        "topo72001",
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"},
		DatacenterNodeHostnames: map[string]string{
			"test-cluster-topo72001-T01": "test-node-01",
		},
		ResetAt: now.Add(time.Hour), CreatedBy: "tester",
	})
	if err != nil {
		t.Fatalf("ResetPipelineTests on an advanced node: %v", err)
	}
	if len(flipped) != 0 {
		t.Fatalf("flipped = %v, want none: the node is not FAILED or CANCELED at the phase", flipped)
	}
	var cnt int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets`).Scan(&cnt); err != nil {
		t.Fatalf("count cutoffs: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("cutoff rows = %d, want 1 for the admitted advanced node", cnt)
	}
}

// a node with recorded history but no projection row (a domain reset cleared
// it) is admitted: there is nothing to flip, but the cutoff and marker land
func TestResetPipelineTests_AdmitsNodeWithoutProjectionRow(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	seedTestHistory(t, ctx, pool, tenantUUID, "test-cluster-topo72001-T01",
		"example_screen_test.star", "screen_test_multi_rack_screen_test", now)

	flipped, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMRST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_multi_rack_screen_test"}},
		DomainName:        "topo72001",
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"},
		DatacenterNodeHostnames: map[string]string{
			"test-cluster-topo72001-T01": "test-node-01",
		},
		ResetAt: now.Add(time.Hour), CreatedBy: "tester",
	})
	if err != nil {
		t.Fatalf("ResetPipelineTests without a projection row: %v", err)
	}
	if len(flipped) != 0 {
		t.Fatalf("flipped = %v, want none: there is no projection row to flip", flipped)
	}
	var cnt int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets`).Scan(&cnt); err != nil {
		t.Fatalf("count cutoffs: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("cutoff rows = %d, want 1 for the projection-less node", cnt)
	}
}

// TestGetNodeStatesForUpdateLocksRows covers the reset's write ordering: once the reset has
// locked a node's projection, a pipeline tick must not be able to record a result against it
// until the reset commits. Without the row lock the tick's pass lands behind the cutoff and the
// next tick reruns a test that already succeeded.
func TestGetNodeStatesForUpdateLocksRows(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	nodeID := "test-cluster-topo72001-T01"
	seedNodeState(t, ctx, pool, tenantUUID, scope, nodeID, "MRST", "FAILED", "MRST", now)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin reset tx: %v", err)
	}
	defer tx.Rollback(ctx)

	states, err := getNodeStatesForUpdate(ctx, tx, []string{nodeID}, scope)
	if err != nil {
		t.Fatalf("getNodeStatesForUpdate: %v", err)
	}
	if _, ok := states[nodeID]; !ok {
		t.Fatalf("states = %v, want an entry for %s", states, nodeID)
	}

	// A second transaction standing in for a pipeline tick. lock_timeout turns the block into a
	// deterministic error instead of a hang, so the test needs no sleep and cannot deadlock.
	tick, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tick tx: %v", err)
	}
	defer tick.Rollback(ctx)
	if _, err := tick.Exec(ctx, `SET LOCAL lock_timeout = '500ms'`); err != nil {
		t.Fatalf("set lock_timeout: %v", err)
	}
	_, updErr := tick.Exec(ctx, `
		UPDATE screentest_pipeline_node_state
		SET current_phase_status = 'PASSED'
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3 AND datacenter_node_id = $4`,
		tenantUUID, scope.ScriptName, scope.EntrypointName, nodeID)
	if updErr == nil {
		t.Fatal("concurrent update succeeded; the reset's state read did not lock the row")
	}
	var pgErr *pgconn.PgError
	if !errors.As(updErr, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("update error = %v, want lock_not_available (55P03)", updErr)
	}
}

// seedOrchestrationIDs keeps every seeded orchestration distinct: the reset's history check
// qualifies a node's rows through orchestration_id, so a shared ID would let one test's run
// vouch for another test's nodes
var seedOrchestrationIDs atomic.Int64

// seedTestHistory records one screentest run in the shape production writes it, which is what
// ResetPipelineTests checks the reset's test target against: the orchestration's run owns the
// screentest_runs row and a node-less orchestration event, while the node's own event is a
// group row under the validation child run, which has no screentest_runs row. Only
// orchestration_id ties the two together
func seedTestHistory(t *testing.T, ctx context.Context, pool pgConn, tenantUUID uuid.UUID,
	nodeID, testScriptName, testWorkflowName string, at time.Time,
) {
	t.Helper()
	orchestrationID := seedOrchestrationIDs.Add(1)
	runID := fmt.Sprintf("trun-%d", orchestrationID)
	childRunID := fmt.Sprintf("trun-%d-child", orchestrationID)
	if _, err := pool.Exec(ctx, `
		INSERT INTO screentest_runs
			(tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection,
			 max_parallel_tests, requested_by, created_at, updated_at)
		VALUES ($1, $2, $2, $3, $4, '{}', 1, 'test-user', $5, $5)`,
		tenantUUID, runID, testScriptName, testWorkflowName, at); err != nil {
		t.Fatalf("seed screentest_runs: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO screentest_history
			(tenant_uuid, occurred_at, orchestration_id, entity_type, test_kind, event_type, workflow_id, run_id)
		VALUES ($1, $2, $3, 'orchestration', $4, 'FAILED', $5, $5)`,
		tenantUUID, at, orchestrationID, testWorkflowName, runID); err != nil {
		t.Fatalf("seed orchestration history: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO screentest_history
			(tenant_uuid, occurred_at, orchestration_id, phase_number, group_id, datacenter_node_id,
			 entity_type, test_kind, event_type, workflow_id, run_id)
		VALUES ($1, $2, $3, 1, 'g1', $4, 'group', $5, 'FAILED', $6, $6)`,
		tenantUUID, at, orchestrationID, nodeID, testWorkflowName, childRunID); err != nil {
		t.Fatalf("seed node history: %v", err)
	}
}

func seedNodeState(t *testing.T, ctx context.Context, pool pgConn, tenantUUID uuid.UUID, scope PipelineScope,
	nodeID, phase, status, nextStep string, at time.Time,
) {
	t.Helper()
	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_pipeline_node_state
			(datacenter_node_id, tenant_uuid, script_name, entrypoint_name, current_phase,
			 current_phase_status, next_step, last_transition_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8)`,
		nodeID, tenantUUID, scope.ScriptName, scope.EntrypointName, phase, status, nextStep, at)
	if err != nil {
		t.Fatalf("seed node state: %v", err)
	}
}

// the settled-at-phase shape is admitted alongside parked: a node terminally
// failed at Phase with no chosen next step is an unrouted exhaustion holding
// for review, and the per-node test reset is the operator's lever for exactly
// that hold
func TestResetPipelineTests_AdmitsSettledAtPhaseShape(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T01", "MRST", "FAILED", "NONE", now)
	seedTestHistory(t, ctx, pool, tenantUUID, "test-cluster-topo72001-T01",
		"example_screen_test.star", "screen_test_multi_rack_screen_test", now)

	flipped, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseMRST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_multi_rack_screen_test"}},
		DomainName:        "topo72001",
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T01"},
		DatacenterNodeHostnames: map[string]string{
			"test-cluster-topo72001-T01": "test-node-01",
		},
		ResetAt: now.Add(time.Hour), CreatedBy: "tester",
	})
	if err != nil {
		t.Fatalf("ResetPipelineTests on the settled-at-phase shape: %v", err)
	}
	if len(flipped) != 1 || flipped[0] != "test-cluster-topo72001-T01" {
		t.Fatalf("flipped = %v, want the settled node moved back to IN_PROGRESS", flipped)
	}
}

// the canceled park is the same waiting-on-a-human shape: a run canceled at
// Phase parks with no chosen next step, and the reset is the operator's exit
// for it exactly as for an unrouted exhaustion
func TestResetPipelineTests_AdmitsCanceledParkShape(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	seedNodeState(t, ctx, pool, tenantUUID, scope, "test-cluster-topo72001-T02", "WLST", "CANCELED", "NONE", now)
	seedTestHistory(t, ctx, pool, tenantUUID, "test-cluster-topo72001-T02",
		"example_screen_test.star", "screen_test_workload_screen_test_example_a_only", now)

	flipped, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
		Scope: scope, Phase: PhaseWLST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_workload_screen_test_example_a_only"}},
		DomainName:        "topo72001",
		DatacenterNodeIDs: []string{"test-cluster-topo72001-T02"},
		DatacenterNodeHostnames: map[string]string{
			"test-cluster-topo72001-T02": "test-node-02",
		},
		ResetAt: now.Add(time.Hour), CreatedBy: "tester",
	})
	if err != nil {
		t.Fatalf("ResetPipelineTests on the canceled-park shape: %v", err)
	}
	if len(flipped) != 1 || flipped[0] != "test-cluster-topo72001-T02" {
		t.Fatalf("flipped = %v, want the parked node moved back to IN_PROGRESS", flipped)
	}
}

// the threshold-override and eligible-node filter writes refuse a scope no
// tick has registered before any write, naming it, so a pipeline that never
// ticked owns no operator state
func testStoreRefusesUnregisteredScopeAtOverrideAndFilterSites(t *testing.T, pool *pgxpool.Pool) {
	ctx := ctxWithTenant(t, uuid.New())
	// a scope named in code: only the registry answers for it
	scope := TouchlessPipelineScope()
	now := time.Now()
	sites := map[string]func() error{
		"append eligible nodes filter": func() error {
			_, err := AppendPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", AppendPipelineEligibleNodesFilterArgs{Scope: scope, NodeIDFilter: "node[01-18]"})
			return err
		},
		"set eligible nodes filter": func() error {
			_, err := SetPipelineEligibleNodesFilter(ctx, pool, "user@fixture.example.com", SetPipelineEligibleNodesFilterArgs{Scope: scope, NodeIDFilter: "node[01-18]"})
			return err
		},
		"create threshold override": func() error {
			_, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
				Scope: scope, DomainName: "domain-a", Phases: []PhaseType{PhaseMRST}, MinNodes: 15, CreatedAt: now,
			})
			return err
		},
		"mark threshold overrides used": func() error {
			_, err := MarkPipelineDomainThresholdOverridesUsed(ctx, pool, MarkPipelineDomainThresholdOverridesUsedArgs{Scope: scope, OverrideIDs: []int64{1}, UsedAt: now})
			return err
		},
		"invalidate threshold overrides": func() error {
			_, err := InvalidatePipelineDomainThresholdOverrides(ctx, pool, InvalidatePipelineDomainThresholdOverridesArgs{
				Scope: scope, OverrideIDs: []int64{1}, InvalidatedAt: now, InvalidatedReason: "reason",
			})
			return err
		},
		"invalidate active threshold overrides for domains": func() error {
			_, err := InvalidateActivePipelineDomainThresholdOverridesForDomains(ctx, pool, InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs{
				Scope: scope, DomainNames: []string{"domain-a"}, InvalidatedAt: now, InvalidatedReason: "reason",
			})
			return err
		},
	}
	for name, run := range sites {
		name, run := name, run
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := run(); err == nil || !strings.Contains(err.Error(), "unregistered pipeline scope "+scope.ScriptName+"/"+scope.EntrypointName) {
				t.Errorf("error = %v, want the unregistered scope refused", err)
			}
		})
	}
}

// no registry row is a normal state: a tenant that never ran the pipeline, or
// none since the deploy. Its reads answer with what exists, which is nothing
func testThresholdOverrideReadsOfAnUnregisteredScopeAreEmpty(t *testing.T, pool *pgxpool.Pool) {
	ctx := ctxWithTenant(t, uuid.New())
	scope := TouchlessPipelineScope()
	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: scope})
	if err != nil || len(active.Overrides) != 0 {
		t.Errorf("active = %+v, %v; want none and no error", active, err)
	}
	latest, err := GetLatestPipelineDomainThresholdOverridesForDomain(ctx, pool, GetLatestPipelineDomainThresholdOverridesForDomainArgs{Scope: scope, DomainName: "domain-a"})
	if err != nil || len(latest.Overrides) != 0 {
		t.Errorf("latest = %+v, %v; want none and no error", latest, err)
	}
	byID, err := GetPipelineDomainThresholdOverride(ctx, pool, GetPipelineDomainThresholdOverrideArgs{Scope: scope, OverrideID: 1})
	if err != nil || byID != nil {
		t.Errorf("by id = %+v, %v; want none and no error", byID, err)
	}
}

// a row filed before the registry existed is read back as stored while its
// scope has no spec to judge it against
func testThresholdOverrideFiledBeforeRegistrationReadsAsStored(t *testing.T, pool *pgxpool.Pool) {
	ctx := ctxWithTenant(t, uuid.New())
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `
		INSERT INTO screentest_pipeline_domain_threshold_overrides
			(tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level, min_nodes, created_by, created_at)
		VALUES (@tenant_uuid, @script_name, @entrypoint_name, 'domain-a', 'MNST', 'domain', 1, 'operator@example.com', NOW())`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "script_name": testPipelineScriptName, "entrypoint_name": testPipelineEntrypointName}); err != nil {
		t.Fatal(err)
	}
	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: testPipelineScope()})
	if err != nil {
		t.Fatal(err)
	}
	if len(active.Overrides) != 1 || active.Overrides[0].Dangling {
		t.Errorf("active = %+v, want the one row, not dangling", active.Overrides)
	}
}

// a unit's reset runs every test it names in one transaction: one cutoff per
// test that has history, one marker per node, a test no node ran is skipped,
// and a call where none ran is refused
func TestResetPipelineTests_ValidatesBeforeWritingAndSkipsNoHistory(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "00000000-0000-0000-0000-000000000001")
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	tenantUUID, tenantErr := resolveTenantFromContext(ctx)
	if tenantErr != nil {
		t.Fatalf("resolve tenant: %v", tenantErr)
	}
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	node, peer := "test-cluster-topo72001-T01", "test-cluster-topo72001-T02"
	seedNodeState(t, ctx, pool, tenantUUID, scope, node, "MNST", "FAILED", "MNST", now)
	seedNodeState(t, ctx, pool, tenantUUID, scope, peer, "MNST", "FAILED", "MNST", now)
	seedTestHistory(t, ctx, pool, tenantUUID, node, "example_screen_test.star", "screen_test_ran", now)
	seedTestHistory(t, ctx, pool, tenantUUID, peer, "example_screen_test.star", "screen_test_also_ran", now)
	args := func(tests ...Validator) ResetPipelineTestsArgs {
		return ResetPipelineTestsArgs{
			Scope: scope, Phase: PhaseMNST, Tests: tests, DomainName: "topo72001",
			DatacenterNodeIDs:       []string{node, peer},
			DatacenterNodeHostnames: map[string]string{node: "test-node-01", peer: "test-node-02"},
			ResetAt:                 now.Add(time.Hour), CreatedBy: "tester",
		}
	}
	count := func(query string, params ...any) int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, query, params...).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}
	cutoffs := func() int {
		return count(`SELECT count(DISTINCT test_workflow_name) FROM screentest_pipeline_resets WHERE datacenter_node_id = ANY($1)`, []string{node, peer})
	}

	// a bad entry refuses the whole call before anything is written
	if _, err := ResetPipelineTests(ctx, pool, "tester", args(Validator{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_ran"}, Validator{ScriptName: "example_screen_test.star", WorkflowName: " "})); !errors.Is(err, ErrResetValidation) {
		t.Fatalf("err = %v, want the malformed test refused", err)
	}
	if got := cutoffs(); got != 0 {
		t.Fatalf("cutoffs after a refused call = %d, want none", got)
	}

	if _, err := ResetPipelineTests(ctx, pool, "tester", args(
		Validator{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_ran"}, Validator{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_also_ran"}, Validator{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_never_ran"})); err != nil {
		t.Fatalf("multi-test reset: %v", err)
	}
	if got := cutoffs(); got != 2 {
		t.Errorf("cutoffs = %d, want one per test with history among the unit", got)
	}
	if got := count(`SELECT count(*) FROM screentest_pipeline_node_transitions WHERE datacenter_node_id = ANY($1) AND transition_type = 'RESET'`, []string{node, peer}); got != 2 {
		t.Errorf("markers = %d, want one per node", got)
	}

	// a call where no test has history is refused, whatever its length
	for _, tests := range [][]Validator{
		{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_never_ran"}},
		{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_never_ran"}, {ScriptName: "example_screen_test.star", WorkflowName: "screen_test_also_never_ran"}},
	} {
		if _, err := ResetPipelineTests(ctx, pool, "tester", args(tests...)); !errors.Is(err, ErrResetValidation) {
			t.Errorf("no-history reset of %v err = %v, want it refused", tests, err)
		}
	}
}

// the marks read carries the newest reset at the phase beside the newest
// routing to remediation from it, counting only what postdates the node's
// newest pipeline-wide cutoff; a node without a reset at the phase is absent
func TestGetPipelineRetestMarks_CarriesTheRoutingFromThePhase(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	scope := PipelineScope{ScriptName: "e2e_touchless_pipeline.star", EntrypointName: "pipeline_main_live"}
	run := createPipelineRunWithIdentity(t, ctx, pool, tenantUUID, "routed-marks", scope.ScriptName, scope.EntrypointName)
	now := time.Date(2026, 7, 23, 0, 0, 0, 0, time.UTC)
	routed, reset := "S0000000201", "S0000000202"
	for _, node := range []string{routed, reset} {
		seedNodeState(t, ctx, pool, tenantUUID, scope, node, "MNST", "FAILED", "MNST", now)
		seedTestHistory(t, ctx, pool, tenantUUID, node, "example_screen_test.star", "screen_test_ran", now)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO screentest_pipeline_node_transitions (tenant_uuid, pipeline_run_id, script_name, entrypoint_name, datacenter_node_id, transition_type, phase, reason_code, created_at)
		VALUES ($1, $2, $3, $4, $5, 'ROUTED_TO_BREAKFIX', 'MNST', 'NONE', $6)`,
		tenantUUID, run.ID, scope.ScriptName, scope.EntrypointName, routed, now.Add(time.Minute)); err != nil {
		t.Fatalf("insert routing: %v", err)
	}
	resetNode := func(node string, at time.Time) {
		t.Helper()
		if _, err := ResetPipelineTests(ctx, pool, "tester", ResetPipelineTestsArgs{
			Scope: scope, Phase: PhaseMNST, Tests: []Validator{{ScriptName: "example_screen_test.star", WorkflowName: "screen_test_ran"}}, DomainName: "topo72001",
			DatacenterNodeIDs: []string{node}, DatacenterNodeHostnames: map[string]string{node: "h-" + node},
			ResetAt: at, CreatedBy: "tester",
		}); err != nil {
			t.Fatalf("reset %s: %v", node, err)
		}
	}
	read := func() map[string]PipelineRetestMarks {
		t.Helper()
		marks, err := GetPipelineRetestMarks(ctx, pool, GetPipelineRetestMarksArgs{
			Scope: scope, Phase: PhaseMNST, DatacenterNodeIDs: []string{routed, reset, "S0000000203"},
		})
		if err != nil {
			t.Fatalf("GetPipelineRetestMarks: %v", err)
		}
		byNode := map[string]PipelineRetestMarks{}
		for _, mark := range marks {
			byNode[mark.DatacenterNodeID] = mark
		}
		return byNode
	}

	resetNode(routed, now.Add(time.Hour))
	resetNode(reset, now.Add(time.Hour))
	byNode := read()
	if len(byNode) != 2 {
		t.Fatalf("marks = %+v, want the two reset nodes", byNode)
	}
	if got := byNode[routed]; got.RoutedAt == nil || !got.RoutedAt.Equal(now.Add(time.Minute)) || !got.ResetAt.Equal(now.Add(time.Hour)) {
		t.Errorf("routed node mark = %+v, want its reset and its routing", got)
	}
	if got := byNode[reset]; got.RoutedAt != nil {
		t.Errorf("reset-only node mark = %+v, want no routing", got)
	}

	// a domain reset of the routed node closes its chain: the earlier reset and
	// routing no longer count, while the test-targeted cutoffs above never did
	if err := ResetPipelineDomain(ctx, pool, "tester", ResetPipelineDomainArgs{
		Scope: scope, DomainName: "topo72001", DatacenterNodeIDs: []string{routed},
		DatacenterNodeHostnames: map[string]string{routed: "h-" + routed}, ResetAt: now.Add(2 * time.Hour),
	}); err != nil {
		t.Fatalf("domain reset: %v", err)
	}
	if byNode = read(); len(byNode) != 1 || byNode[reset].DatacenterNodeID == "" {
		t.Fatalf("marks after the domain reset = %+v, want only the untouched node", byNode)
	}
	resetNode(routed, now.Add(3*time.Hour))
	if got := read()[routed]; got.RoutedAt != nil || !got.ResetAt.Equal(now.Add(3*time.Hour)) {
		t.Errorf("mark after a fresh reset = %+v, want the new reset and no routing", got)
	}
}

// resetOverrideFixture seeds one active override per label at the level its
// phase registers: SNST is domain-level and FAST_IN_RACK rack-level on the spec scope
func resetOverrideFixture(t *testing.T, ctx context.Context, pool *pgxpool.Pool) PipelineScope {
	t.Helper()
	scope := TouchlessPipelineSpecScope()
	registerTestPipeline(t, ctx, pool, scope, []SpecPhase{
		{Name: PhaseSNST, ScopeLevel: ScopeLevelDomain},
		{Name: PhaseFastInRack, ScopeLevel: ScopeLevelRack},
	})
	createdAt := time.Date(2026, 7, 10, 11, 0, 0, 0, time.UTC)
	for _, override := range []struct {
		label string
		phase PhaseType
	}{
		{"gpu-rack-b086", PhaseSNST},
		{"gpu-rack-b121", PhaseSNST},
		{"gpu-rack-b086-r1", PhaseFastInRack},
		{"gpu-rack-b086-r2", PhaseFastInRack},
		{"gpu-rack-b086-r9", PhaseFastInRack},
	} {
		if _, err := CreatePipelineDomainThresholdOverride(ctx, pool, "user@fixture.example.com", CreatePipelineDomainThresholdOverrideArgs{
			Scope: scope, DomainName: override.label, Phases: []PhaseType{override.phase}, MinNodes: 15, CreatedAt: createdAt,
		}); err != nil {
			t.Fatalf("create %s override: %v", override.label, err)
		}
	}
	return scope
}

func activeOverrideLabels(t *testing.T, ctx context.Context, pool *pgxpool.Pool, scope PipelineScope) []string {
	t.Helper()
	active, err := GetActivePipelineDomainThresholdOverrides(ctx, pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: scope})
	if err != nil {
		t.Fatalf("GetActivePipelineDomainThresholdOverrides: %v", err)
	}
	labels := make([]string, 0, len(active.Overrides))
	for _, override := range active.Overrides {
		labels = append(labels, override.DomainName)
	}
	slices.Sort(labels)
	return labels
}

// a domain-wide reset closes the domain's own override and the rack-level
// ones of every rack its nodes sit in, and nobody else's
func TestResetPipelineDomainClosesTheDomainAndItsRacksOverrides(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	scope := resetOverrideFixture(t, ctx, pool)
	if err := ResetPipelineDomain(ctx, pool, "user@fixture.example.com", ResetPipelineDomainArgs{
		Scope: scope, DomainName: "gpu-rack-b086", OverrideRacks: []string{"gpu-rack-b086-r1", "gpu-rack-b086-r2"},
		DatacenterNodeIDs: []string{"dcn-reset-racks"}, DatacenterNodeHostnames: map[string]string{"dcn-reset-racks": "gpu-rack-b086-T01"},
		ResetAt: time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("ResetPipelineDomain: %v", err)
	}
	if got, want := activeOverrideLabels(t, ctx, pool, scope), []string{"gpu-rack-b086-r9", "gpu-rack-b121"}; !slices.Equal(got, want) {
		t.Errorf("active overrides = %v, want %v", got, want)
	}
}

// a rack-scoped reset closes the domain's override and that rack's alone
func TestResetPipelineDomainRackScopeClosesTheDomainAndThatRacksOverrides(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := ctxWithTenant(t, uuid.New())
	scope := resetOverrideFixture(t, ctx, pool)
	if err := ResetPipelineDomain(ctx, pool, "user@fixture.example.com", ResetPipelineDomainArgs{
		Scope: scope, DomainName: "gpu-rack-b086", RackName: "gpu-rack-b086-r1", OverrideRacks: []string{"gpu-rack-b086-r1"},
		DatacenterNodeIDs: []string{"dcn-reset-rack"}, DatacenterNodeHostnames: map[string]string{"dcn-reset-rack": "gpu-rack-b086-T01"},
		ResetAt: time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("ResetPipelineDomain: %v", err)
	}
	if got, want := activeOverrideLabels(t, ctx, pool, scope), []string{"gpu-rack-b086-r2", "gpu-rack-b086-r9", "gpu-rack-b121"}; !slices.Equal(got, want) {
		t.Errorf("active overrides = %v, want %v", got, want)
	}
}

// one node may carry several entries recording different facts; the projection ends on the last
func TestBatchApplyNodeTransitionAppliesDifferentFactsForOneNodeInOrder(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "batch-same-node")
	nodeID := "dcn-batch-same-node"

	transitions, _, failures, err := BatchApplyNodeTransition(ctx, pool, []ApplyNodeTransitionArgs{
		{
			Transition: baseTransitionArgs(run.ID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
			State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		},
		{
			Transition: baseTransitionArgs(run.ID, nodeID, NodeTransitionPhasePassed, PhaseSNST),
			State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusPassed, PhaseSNST),
		},
	})
	if err != nil || len(failures) != 0 || len(transitions) != 2 {
		t.Fatalf("transitions = %d, failures = %+v, err = %v, want both entries landed", len(transitions), failures, err)
	}
	state, err := GetNodeState(ctx, pool, nodeID, testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeState: %v", err)
	}
	if state.CurrentPhaseStatus != PhaseStatusPassed || state.LastTransitionID == nil || *state.LastTransitionID != transitions[1].ID {
		t.Errorf("state = %s anchored at %v, want PASSED anchored at the later transition %d", state.CurrentPhaseStatus, state.LastTransitionID, transitions[1].ID)
	}
}

// a blank-scope run row is corruption; the batch must refuse it before any
// node's transaction, as the single-node path does
func TestBatchApplyNodeTransitionRejectsBlankScopeAndWritesNothing(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	scriptWorkflowRunID := insertScriptWorkflowRun(t, ctx, pool, tenantUUID, "batch-blank-scope")
	var runID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO screentest_pipeline_runs (tenant_uuid, script_workflow_run_id, script_name, entrypoint_name)
		VALUES (@tenant_uuid, @script_workflow_run_id, '', '')
		RETURNING id`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "script_workflow_run_id": scriptWorkflowRunID},
	).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	nodeID := "dcn-batch-blank-scope"
	_, _, _, err := BatchApplyNodeTransition(ctx, pool, []ApplyNodeTransitionArgs{{
		Transition: baseTransitionArgs(runID, nodeID, NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs(nodeID, PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	}})
	if err == nil || !strings.Contains(err.Error(), "script_name and entrypoint_name are required") {
		t.Fatalf("error = %v, want the blank scope refused", err)
	}
	var written int
	if err = pool.QueryRow(ctx, `
		SELECT (SELECT COUNT(*) FROM screentest_pipeline_node_transitions WHERE tenant_uuid = @tenant_uuid)
		     + (SELECT COUNT(*) FROM screentest_pipeline_node_state WHERE tenant_uuid = @tenant_uuid)`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID},
	).Scan(&written); err != nil {
		t.Fatal(err)
	}
	if written != 0 {
		t.Errorf("rows written = %d, want none", written)
	}
}

func applyTestPhaseReset(ctx context.Context, pool *pgxpool.Pool, args ResetNodesFromPhaseArgs, scope PipelineScope, phases []SpecPhase) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return ResetNodesFromPhase(ctx, tx, args, scope, phases)
	})
}

func TestResetFromPhase(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	for name, test := range map[string]func(*testing.T, *pgxpool.Pool){
		"atomic reset":                         testResetNodesFromPhaseAtomic,
		"preserves earlier pass":               testResetFromPhasePreservesEarlierPass,
		"rejects outstanding breakfix handoff": testResetFromPhaseRejectsOutstandingBreakfixHandoff,
	} {
		t.Run(name, func(t *testing.T) {
			test(t, pool)
		})
	}
}

func testResetNodesFromPhaseAtomic(t *testing.T, pool *pgxpool.Pool) {
	tenant := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.String())
	scope := PipelineScope{ScriptName: "reset.star", EntrypointName: "main"}
	at := time.Now().UTC().Truncate(time.Microsecond)
	for id, phase := range map[string]string{"early": "SNST", "target": "MNST", "later": "MRST", "peer": "MRST"} {
		seedNodeState(t, ctx, pool, tenant, scope, id, phase, "PASSED", "NONE", at.Add(-time.Minute))
	}
	phases := []SpecPhase{
		{Name: "SNST", Successor: "MNST", Validator: Validator{ScriptName: "test.star", WorkflowName: "snst"}},
		{Name: "MNST", Successor: "MRST", Validator: Validator{ScriptName: "test.star", WorkflowName: "mnst"}},
		{Name: "MRST", Validator: Validator{ScriptName: "test.star", WorkflowName: "mrst", PhaseName: "late"}},
	}
	args := ResetNodesFromPhaseArgs{
		DatacenterNodeIDs:       []string{"early", "target", "later", "missing"},
		DomainByHostname:        map[string]string{"h1": "d1", "h2": "d1", "h3": "d2", "h4": "d2"},
		DatacenterNodeHostnames: map[string]string{"early": "h1", "target": "h2", "later": "h3", "missing": "h4"},
		CreatedBy:               "operator", ResetAt: at, Phase: PhaseMNST,
	}
	unknown := args
	unknown.Phase = PhaseWLST
	if err := applyTestPhaseReset(ctx, pool, unknown, scope, phases); !errors.Is(err, ErrResetValidation) || !strings.Contains(err.Error(), "WLST") {
		t.Fatalf("unknown phase: got %v, want validation error naming WLST", err)
	}
	// PostgreSQL rejects a NUL in the marker's domain after the cutoffs have been inserted.
	bad := args
	bad.DomainByHostname = maps.Clone(args.DomainByHostname)
	bad.DomainByHostname["h4"] = "invalid\x00domain"
	if err := applyTestPhaseReset(ctx, pool, bad, scope, phases); err == nil || !strings.Contains(err.Error(), "failed to insert reset transitions") {
		t.Fatalf("invalid reset marker: %v", err)
	}
	var partial int
	tenantArgs := pgx.NamedArgs{"tenant_uuid": tenant}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets WHERE tenant_uuid = @tenant_uuid`, tenantArgs).Scan(&partial); err != nil || partial != 0 {
		t.Fatalf("partial write = %d, %v", partial, err)
	}
	reset := func() {
		t.Helper()
		if err := applyTestPhaseReset(ctx, pool, args, scope, phases); err != nil {
			t.Fatal(err)
		}
	}
	reset()
	var markers []string
	if err := pool.QueryRow(ctx, `SELECT array_agg(hostname || '/' || domain_name ORDER BY hostname)
		FROM screentest_pipeline_node_transitions WHERE tenant_uuid = @tenant_uuid AND transition_type = 'RESET'`,
		tenantArgs).Scan(&markers); err != nil || !slices.Equal(markers, []string{"h1/d1", "h2/d1", "h3/d2", "h4/d2"}) {
		t.Fatalf("reset markers = %v, %v", markers, err)
	}
	for id, want := range map[string]PhaseType{"early": "SNST", "target": "MNST", "later": "MNST", "peer": "MRST"} {
		state, err := GetNodeState(ctx, pool, id, scope)
		if err != nil || state.CurrentPhase != want {
			t.Fatalf("%s state = %+v: %v", id, state, err)
		}
		if want == "MNST" && (state.CurrentPhaseStatus != PhaseStatusDiscovered || state.NextStep != want || state.LastTransitionID == nil) {
			t.Fatalf("rewound state = %+v", state)
		}
	}
	_, err := pool.Exec(ctx, `UPDATE screentest_pipeline_node_state
		SET current_phase = 'MRST', last_transition_at = @newer_transition_at
		WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = 'later'`, pgx.NamedArgs{
		"tenant_uuid":         tenant,
		"newer_transition_at": at.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	reset()
	state, err := GetNodeState(ctx, pool, "later", scope)
	if err != nil || state.CurrentPhase != "MRST" {
		t.Fatalf("retry rewound newer state: %+v, %v", state, err)
	}
	var rows int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets
		WHERE tenant_uuid = @tenant_uuid AND reset_phase IS NOT NULL`, tenantArgs).Scan(&rows)
	if err != nil || rows != 8 {
		t.Fatalf("cutoffs = %d, %v", rows, err)
	}
}

func testResetFromPhasePreservesEarlierPass(t *testing.T, pool *pgxpool.Pool) {
	tenant := uuid.New()
	ctx := ctxWithTenant(t, tenant)
	run := createPipelineRun(t, ctx, pool, tenant, "reset-pass")
	for _, phase := range []PhaseType{PhaseSNST, PhaseMNST, PhaseMRST} {
		applyTransitionForTest(t, ctx, pool, baseTransitionArgs(run.ID, "node", NodeTransitionPhasePassed, phase), baseStateArgs("node", phase, PhaseStatusPassed, PhaseNone))
	}
	// A newer handoff superseded the old SNST route. Clearing that handoff
	// must not revive a nomination for breakfix.
	applyTransitionForTest(t, ctx, pool, baseTransitionArgs(run.ID, "node", NodeTransitionRoutedToBreakfix, PhaseSNST), baseStateArgs("node", PhaseSNST, PhaseStatusFailed, PhaseNone))
	applyTransitionForTest(t, ctx, pool, baseTransitionArgs(run.ID, "node", NodeTransitionMovedToNextPhaseReservation, PhaseMRST), baseStateArgs("node", PhaseMRST, PhaseStatusPassed, PhaseNone))
	scope := testPipelineScope()
	phases := []SpecPhase{
		{Name: PhaseMNST, Successor: PhaseMRST, Validator: Validator{ScriptName: "test.star", WorkflowName: "mnst"}},
		{Name: PhaseMRST, Validator: Validator{ScriptName: "test.star", WorkflowName: "mrst"}},
	}
	args := ResetNodesFromPhaseArgs{
		Phase: PhaseMNST, CreatedBy: "operator", ResetAt: time.Now().Add(time.Minute),
		DatacenterNodeIDs: []string{"node"}, DatacenterNodeHostnames: map[string]string{"node": "host"},
		DomainByHostname: map[string]string{"host": "domain"},
	}
	if err := applyTestPhaseReset(ctx, pool, args, scope, phases); err != nil {
		t.Fatal(err)
	}
	stories, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{Scope: scope, DatacenterNodeIDs: args.DatacenterNodeIDs, ApplyResets: true, IncludePassedPhases: true})
	if err != nil || len(stories) != 1 || !slices.Equal(stories[0].PassedPhases, []PhaseType{PhaseSNST}) || stories[0].CurrentPhase != PhaseMNST {
		t.Fatalf("stories after reset = %+v: %v", stories, err)
	}
	routes, err := GetNodeLastTransitions(ctx, pool, GetNodeLastTransitionsArgs{Scope: scope, DatacenterNodeIDs: args.DatacenterNodeIDs, ApplyResets: true, TransitionTypes: []NodeTransitionType{NodeTransitionRoutedToBreakfix, NodeTransitionMovedToNextPhaseReservation}})
	if err != nil || len(routes) != 0 {
		t.Fatalf("superseded route revived: %+v, %v", routes, err)
	}
	marks, err := GetPipelineRetestMarks(ctx, pool, GetPipelineRetestMarksArgs{Scope: scope, Phase: PhaseMNST, DatacenterNodeIDs: args.DatacenterNodeIDs})
	if err != nil || len(marks) != 0 {
		t.Fatalf("manual phase reset counted as remediation retest: %+v: %v", marks, err)
	}
}

func testResetFromPhaseRejectsOutstandingBreakfixHandoff(t *testing.T, pool *pgxpool.Pool) {
	tenant := uuid.New()
	ctx := ctxWithTenant(t, tenant)
	run := createPipelineRun(t, ctx, pool, tenant, "breakfix-reset")
	scope := testPipelineScope()
	record := func(node string, transition NodeTransitionType, status PhaseStatusType) {
		t.Helper()
		applyTransitionForTest(t, ctx, pool, baseTransitionArgs(run.ID, node, transition, PhaseMNST), baseStateArgs(node, PhaseMNST, status, PhaseNone))
	}
	record("peer", NodeTransitionPhasePassed, PhaseStatusPassed)
	record("away", NodeTransitionRoutedToBreakfix, PhaseStatusFailed)
	// A newer status row must not hide the outstanding handoff.
	record("away", NodeTransitionPhaseSkipped, PhaseStatusSkipped)
	phases := []SpecPhase{
		{Name: PhaseMNST, Validator: Validator{ScriptName: "test.star", WorkflowName: "mnst"}},
	}
	args := ResetNodesFromPhaseArgs{
		Phase: PhaseMNST, CreatedBy: "operator", DomainByHostname: map[string]string{"peer-host": "domain-a", "away-host": "domain-b"}, ResetAt: time.Now().UTC().Truncate(time.Microsecond),
		DatacenterNodeIDs: []string{"peer", "away"}, DatacenterNodeHostnames: map[string]string{"peer": "peer-host", "away": "away-host"},
	}
	err := applyTestPhaseReset(ctx, pool, args, scope, phases)
	if !errors.Is(err, ErrResetValidation) || !strings.Contains(err.Error(), "away-host") {
		t.Fatalf("outstanding handoff: got %v, want validation error naming away-host", err)
	}
	var cutoffs, markers int
	err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM screentest_pipeline_resets WHERE tenant_uuid = @tenant_uuid),
		(SELECT count(*) FROM screentest_pipeline_node_transitions WHERE tenant_uuid = @tenant_uuid AND transition_type = 'RESET')`,
		pgx.NamedArgs{"tenant_uuid": tenant}).Scan(&cutoffs, &markers)
	if err != nil || cutoffs != 0 || markers != 0 {
		t.Fatalf("rejected reset wrote %d cutoffs and %d markers: %v", cutoffs, markers, err)
	}
	for id, want := range map[string]PhaseStatusType{"peer": PhaseStatusPassed, "away": PhaseStatusSkipped} {
		state, err := GetNodeState(ctx, pool, id, scope)
		if err != nil || state.CurrentPhaseStatus != want {
			t.Fatalf("state of %s after refusal = %+v, %v", id, state, err)
		}
	}

	record("away", NodeTransitionMovedToNextPhaseReservation, PhaseStatusInProgress)
	args.ResetAt = time.Now().UTC().Truncate(time.Microsecond)
	if err := applyTestPhaseReset(ctx, pool, args, scope, phases); err != nil {
		t.Fatalf("reset after recorded return: %v", err)
	}
	record("peer", NodeTransitionRoutedToBreakfix, PhaseStatusFailed)
	args.ResetAt = time.Now().UTC().Truncate(time.Microsecond)
	if err := applyTestPhaseReset(ctx, pool, args, scope, phases); !errors.Is(err, ErrResetValidation) || !strings.Contains(err.Error(), "peer-host") {
		t.Fatalf("new reset during second handoff: %v", err)
	}
}
