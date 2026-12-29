// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestStore_InsertWorkflowRun(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, storeErr := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if storeErr != nil {
		t.Fatalf("Failed to create main store: %v", storeErr)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Create test data - use NULL script_id for discovery phase
	run := &store.WorkflowRun{
		WorkflowID:        "test-workflow-id",
		RunID:             "test-run-id",
		ScriptID:          nil, // Will be populated during analysis
		ScriptName:        "pending-analysis",
		ScriptSHA256:      "",
		ExecutionMetadata: json.RawMessage(`{"cluster": "test"}`),
		StartedAt:         time.Now(),
		Status:            "RUNNING",
		IndexedByVersion:  indexer.IndexerVersion,
		IndexingRetries:   0,
	}

	// Test insert
	err := insertTestWorkflowRun(ctx, indexerStore, run)
	if err != nil {
		t.Fatalf("Failed to insert workflow run: %v", err)
	}

	if run.ID == 0 {
		t.Error("Expected ID to be set after insert")
	}

	// Test retrieve
	retrieved, err := indexerStore.GetWorkflowRun(ctx, run.WorkflowID, run.RunID)
	if err != nil {
		t.Fatalf("Failed to get workflow run: %v", err)
	}

	if retrieved.ScriptName != run.ScriptName {
		t.Errorf("Expected script name %s, got %s", run.ScriptName, retrieved.ScriptName)
	}
}

func TestStore_GetRecentRuns(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Get recent runs from empty database
	runs, err := indexerStore.GetRecentRuns(ctx, 10)
	if err != nil {
		t.Fatalf("Failed to get recent runs: %v", err)
	}

	if len(runs) != 0 {
		t.Errorf("Expected 0 runs, got %d", len(runs))
	}
}

func TestStore_UpdateRun_TenantScopedWithDuplicateWorkflowIDs(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	if _, execErr := pool.Exec(ctx, `ALTER TABLE script_workflow_runs DROP CONSTRAINT IF EXISTS script_workflow_runs_workflow_id_run_id_key`); execErr != nil {
		t.Fatalf("Failed to drop legacy workflow run constraint for test setup: %v", execErr)
	}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)
	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "dup-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "dup-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	for _, tc := range []struct {
		ctx      context.Context
		scriptID *uuid.UUID
		name     string
	}{
		{ctxA, &scriptA.ID, "dup-a.star"},
		{ctxB, &scriptB.ID, "dup-b.star"},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        "wf-shared",
			RunID:             "run-shared",
			ScriptID:          tc.scriptID,
			ScriptName:        tc.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Hour),
			Status:            "RUNNING",
		}
		if insertErr := insertTestWorkflowRun(tc.ctx, indexerStore, run); insertErr != nil {
			t.Fatalf("Failed to insert run for %s: %v", tc.name, insertErr)
		}
	}

	completedAt := time.Now()
	lastAnalyzedAt := completedAt.Add(-time.Minute)
	if updateErr := indexerStore.UpdateRun(ctxA, "wf-shared", "run-shared", &indexer.IndexerRunUpdate{
		Status:           "COMPLETED",
		CompletedAt:      &completedAt,
		LastAnalyzedAt:   &lastAnalyzedAt,
		IndexedByVersion: indexer.IndexerVersion,
		IndexingRetries:  1,
	}); updateErr != nil {
		t.Fatalf("UpdateRun for tenant A failed: %v", updateErr)
	}

	runA, err := mainStore.GetWorkflowRun(ctxA, "wf-shared", "run-shared")
	if err != nil {
		t.Fatalf("Failed to get tenant A run: %v", err)
	}
	runB, err := mainStore.GetWorkflowRun(ctxB, "wf-shared", "run-shared")
	if err != nil {
		t.Fatalf("Failed to get tenant B run: %v", err)
	}

	if runA.Status != "COMPLETED" {
		t.Fatalf("Tenant A status = %s, want COMPLETED", runA.Status)
	}
	if runA.CompletedAt == nil {
		t.Fatal("Tenant A completed_at was not updated")
	}
	if runB.Status != "RUNNING" {
		t.Fatalf("Tenant B status = %s, want RUNNING", runB.Status)
	}
	if runB.CompletedAt != nil {
		t.Fatalf("Tenant B completed_at = %v, want nil", runB.CompletedAt)
	}
	if runB.LastAnalyzedAt != nil {
		t.Fatalf("Tenant B last_analyzed_at = %v, want nil", runB.LastAnalyzedAt)
	}
}

func TestStore_UpdateRun_WritesAnalysisWithState(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slogt.New(t))
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	insertTestTenants(t, pool, tenantA)
	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	script, err := mainStore.AddNewScript(ctxA, "analysis.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script: %v", err)
	}

	// The run starts in the default tenant and the analysis finds a script of tenant A.
	if _, insertErr := mainStore.InsertWorkflowRun(ctx, "wf-analysis", "run-analysis", "pending-analysis", json.RawMessage(`{}`), time.Now().Add(-time.Hour), nil, false); insertErr != nil {
		t.Fatalf("Failed to insert workflow run: %v", insertErr)
	}
	lastAnalyzedAt := time.Now()
	if updateErr := indexerStore.UpdateRun(ctx, "wf-analysis", "run-analysis", &indexer.IndexerRunUpdate{
		Status:           "RUNNING",
		LastAnalyzedAt:   &lastAnalyzedAt,
		IndexedByVersion: indexer.IndexerVersion,
		HistoryLength:    12,
		Analysis: &store.WorkflowRunAnalysisUpdate{
			ScriptID:     &script.ID,
			ScriptSHA256: script.ContentsSHA256,
			WorkflowName: stringPtr("main"),
		},
	}); updateErr != nil {
		t.Fatalf("UpdateRun with analysis failed: %v", updateErr)
	}

	run, err := mainStore.GetWorkflowRun(ctxA, "wf-analysis", "run-analysis")
	if err != nil {
		t.Fatalf("Failed to get the run in the tenant of its script: %v", err)
	}
	if run.ScriptID == nil || *run.ScriptID != script.ID || run.ScriptSHA256 != script.ContentsSHA256 || run.WorkflowName == nil || *run.WorkflowName != "main" {
		t.Errorf("script fields = (%v, %q, %v), want (%v, %q, main)", run.ScriptID, run.ScriptSHA256, run.WorkflowName, script.ID, script.ContentsSHA256)
	}
	if run.LastAnalyzedAt == nil || run.IndexedByVersion != indexer.IndexerVersion || run.HistoryLength != 12 {
		t.Errorf("state = (%v, %d, %d), want (set, %d, 12)", run.LastAnalyzedAt, run.IndexedByVersion, run.HistoryLength, indexer.IndexerVersion)
	}

	// An update with no analysis keeps the script fields.
	if updateErr := indexerStore.UpdateRun(ctxA, "wf-analysis", "run-analysis", &indexer.IndexerRunUpdate{
		Status:           "RUNNING",
		IndexedByVersion: indexer.IndexerVersion,
		HistoryLength:    15,
	}); updateErr != nil {
		t.Fatalf("UpdateRun without analysis failed: %v", updateErr)
	}

	runs, err := indexerStore.GetRunsToIndex(ctx, 10, time.Now())
	if err != nil {
		t.Fatalf("GetRunsToIndex failed: %v", err)
	}
	if len(runs) != 1 || runs[0].HistoryLength != 15 {
		t.Fatalf("GetRunsToIndex = %+v, want one run with history length 15", runs)
	}
	run, err = mainStore.GetWorkflowRun(ctxA, "wf-analysis", "run-analysis")
	if err != nil {
		t.Fatalf("Failed to get the run after the second update: %v", err)
	}
	if run.ScriptID == nil || *run.ScriptID != script.ID || run.ScriptSHA256 != script.ContentsSHA256 || run.WorkflowName == nil || *run.WorkflowName != "main" {
		t.Errorf("script fields after an update with no analysis = (%v, %q, %v), want them unchanged", run.ScriptID, run.ScriptSHA256, run.WorkflowName)
	}
}

func TestStore_UpdateRun_DefaultsToDefaultTenant(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	run := &store.WorkflowRun{
		WorkflowID:        "wf-no-tenant",
		RunID:             "run-no-tenant",
		ScriptName:        "pending-analysis",
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         time.Now(),
		Status:            "RUNNING",
	}
	if err := insertTestWorkflowRun(ctx, indexerStore, run); err != nil {
		t.Fatalf("Failed to insert workflow run: %v", err)
	}

	updateErr := indexerStore.UpdateRun(ctx, run.WorkflowID, run.RunID, &indexer.IndexerRunUpdate{
		Status:           "COMPLETED",
		IndexedByVersion: indexer.IndexerVersion,
	})
	if updateErr != nil {
		t.Fatalf("UpdateRun without tenant: %v", updateErr)
	}

	updated, getErr := indexerStore.GetWorkflowRun(ctx, run.WorkflowID, run.RunID)
	if getErr != nil {
		t.Fatalf("GetWorkflowRun after UpdateRun: %v", getErr)
	}
	if updated.Status != "COMPLETED" {
		t.Fatalf("UpdateRun should update the default-tenant row, got status %q", updated.Status)
	}
}

func TestSanitizeJSONBytes(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{`{"plain":"text"}`, `{"plain":"text"}`},
		{`["\\u0000","\\\\u0000"]`, `["\\u0000","\\\\u0000"]`},
		{`["\\\u0000","\\\\\u0000"]`, `["\\[CTRL]","\\\\[CTRL]"]`},
		{`"\u0000\\u0000\u0000"`, `"[CTRL]\\u0000[CTRL]"`},
		{
			`["\"\/\b\f\n\r\t\u0001\u001F\uD834\uDD1E",9007199254740993,"\u0000"]`,
			`["\"\/\b\f\n\r\t\u0001\u001F\uD834\uDD1E",9007199254740993,"[CTRL]"]`,
		},
	} {
		got, err := sanitizeJSONBytes([]byte(tc.input))
		if err != nil {
			t.Errorf("sanitizeJSONBytes(%s): %v", tc.input, err)
			continue
		}
		if string(got) != tc.want {
			t.Errorf("sanitizeJSONBytes(%s) = %s, want %s", tc.input, got, tc.want)
		}
	}
}

func testBulkInsertNewEventsJSONB(t *testing.T, indexerStore *ScriptStore) {
	ctx := t.Context()
	run := &store.WorkflowRun{
		WorkflowID: "unicode-test-workflow", RunID: "run-1", ScriptName: "test.star",
		ExecutionMetadata: []byte(`{}`), StartedAt: time.Now(), Status: "RUNNING",
	}
	if err := insertTestWorkflowRun(ctx, indexerStore, run); err != nil {
		t.Fatalf("Failed to create workflow run: %v", err)
	}

	args := []any{`\u0000`, `\\u0000`, "雪\n\t\x01\x1f", map[string]any{
		`key\u0000`: []any{`quoted "\u001F"`, `\\\u0000`},
		"key\x01":   "another control",
	}}
	kwargs := map[string]any{"key\x00": "before\x00after\x00", `key\u0000`: `\u0000`}

	events := []scriptworkflow.Event{
		scriptworkflow.NewFunctionCallEvent("test_function", args, kwargs, "test.star:10"),
		scriptworkflow.NewFunctionReturnEvent("test_function", []any{"return\u0000value"}),
		scriptworkflow.NewFunctionErrorEvent("error_function", "error\u0000message\u0000here"),
		scriptworkflow.NewActivityStartEvent("test_activity", []any{"activity\u0000arg"}),
		scriptworkflow.NewActivityCompleteEvent("test_activity", map[string]any{"result": "success\u0000value"}),
		scriptworkflow.NewActivityFailEvent("fail_activity", "activity\u0000failed"),
	}

	for i, event := range events {
		event.SetSequenceID(i + 1)
	}

	if err := indexerStore.BulkInsertNewEvents(ctx, run.ID, analysisLogForEvents(t, events)); err != nil {
		t.Fatal(err)
	}
	stored, err := indexerStore.GetWorkflowEvents(ctx, run.WorkflowID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != len(events) {
		t.Fatalf("stored %d events, want %d", len(stored), len(events))
	}
	if last := stored[len(stored)-1].SequenceID; last != len(events) {
		t.Errorf("last sequence ID = %d, want %d", last, len(events))
	}
	var call scriptworkflow.FunctionCallEvent
	if err = json.Unmarshal(stored[0].EventData, &call); err != nil {
		t.Fatal(err)
	}
	wantKwargs := map[string]any{"key[CTRL]": "before[CTRL]after[CTRL]", `key\u0000`: `\u0000`}
	if !reflect.DeepEqual(call.Details.Args, args) || !reflect.DeepEqual(call.Details.Kwargs, wantKwargs) {
		t.Errorf("unexpected JSONB arguments: %s", stored[0].EventData)
	}

	// A key collision after a full COPY batch must roll back only the new rows.
	for i := range bulkEventInsertBatchSize {
		event := scriptworkflow.NewFunctionReturnEvent("test_function", []any{i})
		event.SetSequenceID(len(events) + 1)
		events = append(events, event)
	}
	collision := scriptworkflow.NewActivityCompleteEvent("test_activity", map[string]any{
		"nested": map[string]any{"key\x00": 1, "key[CTRL]": 2},
	})
	collision.SetSequenceID(len(events) + 1)
	events = append(events, collision)
	err = indexerStore.BulkInsertNewEvents(ctx, run.ID, analysisLogForEvents(t, events))
	if err == nil || !strings.Contains(err.Error(), "duplicate object key") {
		t.Fatalf("expected a key collision after NUL replacement, got %v", err)
	}
	after, err := indexerStore.GetWorkflowEvents(ctx, run.WorkflowID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(after, stored) {
		t.Fatalf("rollback changed committed events: got %d, want %d", len(after), len(stored))
	}
}

func TestStore_GetRunningWorkflows(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Test empty database
	t.Run("EmptyDatabase", func(t *testing.T) {
		var result *WorkflowRunsResult
		result, err = indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{Page: 1, PageSize: 50})
		if err != nil {
			t.Fatalf("Failed to get workflow runs: %v", err)
		}
		if len(result.Workflows) != 0 {
			t.Errorf("Expected 0 workflow runs, got %d", len(result.Workflows))
		}
		if result.TotalCount != 0 {
			t.Errorf("Expected 0 total count, got %d", result.TotalCount)
		}
	})

	// Setup test data - first create actual scripts in the database
	now := time.Now()

	// Create scripts with different versions
	oldScriptID := uuid.New()
	currentScriptID := uuid.New()
	differentScriptID := uuid.New()

	_, err = pool.Exec(ctx, `
		INSERT INTO scripts (id, name, contents, created_at, tags) VALUES
		($1, 'test_script.star', 'old version content', $2, ARRAY['legacy']::text[]),
		($3, 'test_script.star', 'current version content', $4, ARRAY['maintenance', 'gpu']::text[]),
		($5, 'different_script.star', 'only version content', $6, ARRAY['other']::text[])
	`,
		oldScriptID, now.Add(-2*time.Hour), // older version
		currentScriptID, now.Add(-1*time.Hour), // newer/current version
		differentScriptID, now.Add(-30*time.Minute)) // different script
	if err != nil {
		t.Fatalf("Failed to insert test scripts: %v", err)
	}

	t.Run("ScriptTagOptions", func(t *testing.T) {
		tags, tagErr := indexerStore.GetScriptTagOptions(ctx)
		if tagErr != nil {
			t.Fatalf("Failed to get script tag options: %v", tagErr)
		}
		if strings.Join(tags, ",") != "gpu,legacy,maintenance,other" {
			t.Errorf("Expected sorted script tag options, got %v", tags)
		}
	})

	// Get the computed SHA256 hashes for our test expectations
	rows, err := pool.Query(ctx, `
		SELECT id, contents_sha256 FROM scripts 
		WHERE id IN ($1, $2, $3)
		ORDER BY created_at
	`, oldScriptID, currentScriptID, differentScriptID)
	if err != nil {
		t.Fatalf("Failed to query script hashes: %v", err)
	}

	var oldHash, currentHash, differentHash string
	scriptHashes := make(map[uuid.UUID]string)

	for rows.Next() {
		var id uuid.UUID
		var hash string
		if err := rows.Scan(&id, &hash); err != nil {
			t.Fatalf("Failed to scan script: %v", err)
		}
		scriptHashes[id] = hash
	}
	rows.Close()

	oldHash = scriptHashes[oldScriptID]
	currentHash = scriptHashes[currentScriptID]
	differentHash = scriptHashes[differentScriptID]

	// Create workflows using the actual script IDs and computed hashes
	workflows := []*store.WorkflowRun{
		// Running workflow with current version
		{
			WorkflowID:       "wf-current",
			RunID:            "run-1",
			ScriptID:         &currentScriptID, // current version
			ScriptName:       "test_script.star",
			WorkflowName:     stringPtr("main"),
			ScriptSHA256:     currentHash,
			StartedAt:        now.Add(-30 * time.Minute),
			Status:           "RUNNING",
			IndexedByVersion: indexer.IndexerVersion,
		},
		// Running workflow with older version (behind)
		{
			WorkflowID:       "wf-behind",
			RunID:            "run-2",
			ScriptID:         &oldScriptID, // old version
			ScriptName:       "test_script.star",
			WorkflowName:     stringPtr("secondary"),
			ScriptSHA256:     oldHash,
			StartedAt:        now.Add(-60 * time.Minute),
			Status:           "RUNNING",
			IndexedByVersion: indexer.IndexerVersion,
		},
		// Newer version of same script (completed) - should be excluded from results
		{
			WorkflowID:       "wf-latest",
			RunID:            "run-3",
			ScriptID:         &currentScriptID, // current version
			ScriptName:       "test_script.star",
			WorkflowName:     stringPtr("main"),
			ScriptSHA256:     currentHash,
			StartedAt:        now.Add(-10 * time.Minute),
			CompletedAt:      timePtr(now.Add(-5 * time.Minute)),
			Status:           "COMPLETED",
			IndexedByVersion: indexer.IndexerVersion,
		},
		// Running workflow with different script
		{
			WorkflowID:       "wf-different-script",
			RunID:            "run-4",
			ScriptID:         &differentScriptID, // only version of different script
			ScriptName:       "different_script.star",
			WorkflowName:     stringPtr("workflow"),
			ScriptSHA256:     differentHash,
			StartedAt:        now.Add(-45 * time.Minute),
			Status:           "RUNNING",
			IndexedByVersion: indexer.IndexerVersion,
		},
		// Non-running workflow (should be excluded)
		{
			WorkflowID:       "wf-completed",
			RunID:            "run-5",
			ScriptID:         &currentScriptID, // current version
			ScriptName:       "test_script.star",
			WorkflowName:     stringPtr("main"),
			ScriptSHA256:     currentHash,
			StartedAt:        now.Add(-120 * time.Minute),
			CompletedAt:      timePtr(now.Add(-100 * time.Minute)),
			Status:           "COMPLETED",
			IndexedByVersion: indexer.IndexerVersion,
		},
	}

	// Insert all workflows
	for _, wf := range workflows {
		wf.ExecutionMetadata = json.RawMessage(`{}`)
		err := insertTestWorkflowRun(ctx, indexerStore, wf)
		if err != nil {
			t.Fatalf("Failed to insert workflow %s: %v", wf.WorkflowID, err)
		}
	}

	// Add some function call events to running workflows
	functionEvents := []struct {
		workflowID string
		events     []scriptworkflow.Event
	}{
		{
			workflowID: "wf-current",
			events: []scriptworkflow.Event{
				scriptworkflow.NewFunctionCallEvent("initialize", []any{}, nil, "test.star:5"),
				scriptworkflow.NewFunctionReturnEvent("initialize", []any{true}),
				scriptworkflow.NewFunctionCallEvent("process_data", []any{"input1"}, nil, "test.star:15"),
			},
		},
		{
			workflowID: "wf-behind",
			events: []scriptworkflow.Event{
				scriptworkflow.NewFunctionCallEvent("old_function", []any{}, nil, "test.star:3"),
				scriptworkflow.NewFunctionReturnEvent("old_function", []any{"result"}),
			},
		},
		{
			workflowID: "wf-different-script",
			events: []scriptworkflow.Event{
				scriptworkflow.NewFunctionCallEvent("unknown_func", []any{}, nil, "different.star:1"),
			},
		},
	}

	for _, fe := range functionEvents {
		// Find the workflow run ID
		var workflowRunID int64
		for _, wf := range workflows {
			if wf.WorkflowID == fe.workflowID {
				workflowRunID = wf.ID
				break
			}
		}

		// Set sequence IDs and timing
		for i, event := range fe.events {
			event.SetSequenceID(i + 1)
			event.SetTiming(&scriptworkflow.TemporalTimingInfo{
				Timestamp: now.Add(-time.Duration(len(fe.events)-i) * 5 * time.Minute),
			})
		}

		err := indexerStore.BulkInsertNewEvents(ctx, workflowRunID, analysisLogForEvents(t, fe.events))
		if err != nil {
			t.Fatalf("Failed to insert events for %s: %v", fe.workflowID, err)
		}
	}

	// Test getting running workflows
	t.Run("RunningWorkflowsWithEvents", func(t *testing.T) {
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{WorkflowStatus: "RUNNING", Page: 1, PageSize: 50})
		if err != nil {
			t.Fatalf("Failed to get running workflows: %v", err)
		}

		if len(result.Workflows) != 3 {
			t.Errorf("Expected 3 running workflows, got %d", len(result.Workflows))
		}

		if result.TotalCount != 3 {
			t.Errorf("Expected total count of 3, got %d", result.TotalCount)
		}

		running := result.Workflows

		// Verify the results (should be ordered by started_at DESC)
		// wf-current: -30min, wf-behind: -60min, wf-different-script: -45min
		// So order should be: wf-current (most recent), wf-different-script, wf-behind
		expectedOrder := []string{"wf-current", "wf-different-script", "wf-behind"}
		for i, expected := range expectedOrder {
			if running[i].WorkflowID != expected {
				t.Errorf("Expected workflow %d to be %s, got %s", i, expected, running[i].WorkflowID)
			}
		}

		// Check specific workflow details
		for _, wf := range running {
			switch wf.WorkflowID {
			case "wf-current":
				if !wf.IsCurrentVersion() {
					t.Errorf("Expected wf-current to be current version, got versions_behind=%v", wf.VersionsBehind)
				}
				if wf.IsBehindLatest() {
					t.Error("Expected wf-current to not be behind latest")
				}
				if wf.VersionStatus() != "Current" {
					t.Errorf("Expected version status 'Current', got '%s'", wf.VersionStatus())
				}
				if wf.LatestFunctionName == nil || *wf.LatestFunctionName != "process_data" {
					t.Errorf("Expected latest function 'process_data', got %v", wf.LatestFunctionName)
				}
				if strings.Join(wf.ScriptTags, ",") != "maintenance,gpu" {
					t.Errorf("Expected script tags maintenance,gpu, got %v", wf.ScriptTags)
				}
				if wf.RuntimeSeconds < 1700 || wf.RuntimeSeconds > 2000 { // ~30 minutes
					t.Errorf("Expected runtime ~1800 seconds, got %d", wf.RuntimeSeconds)
				}

			case "wf-behind":
				if wf.IsCurrentVersion() {
					t.Error("Expected wf-behind to not be current version")
				}
				if !wf.IsBehindLatest() {
					t.Error("Expected wf-behind to be behind latest")
				}
				if wf.VersionsBehind == nil || *wf.VersionsBehind != 1 {
					t.Errorf("Expected wf-behind to be 1 version behind, got %v", wf.VersionsBehind)
				}
				if wf.VersionStatus() != "1 versions behind" {
					t.Errorf("Expected version status '1 versions behind', got '%s'", wf.VersionStatus())
				}
				if wf.LatestFunctionName == nil || *wf.LatestFunctionName != "old_function" {
					t.Errorf("Expected latest function 'old_function', got %v", wf.LatestFunctionName)
				}
				if strings.Join(wf.ScriptTags, ",") != "legacy" {
					t.Errorf("Expected script tags legacy, got %v", wf.ScriptTags)
				}

			case "wf-different-script":
				if !wf.IsCurrentVersion() {
					t.Errorf("Expected wf-different-script to be current (only version), got versions_behind=%v", wf.VersionsBehind)
				}
				if wf.IsBehindLatest() {
					t.Error("Expected wf-different-script to not be flagged as behind (only version)")
				}
				if wf.VersionStatus() != "Current" {
					t.Errorf("Expected version status 'Current', got '%s'", wf.VersionStatus())
				}
				if wf.LatestFunctionName == nil || *wf.LatestFunctionName != "unknown_func" {
					t.Errorf("Expected latest function 'unknown_func', got %v", wf.LatestFunctionName)
				}
			}
		}
	})

	// Test with no events
	t.Run("RunningWorkflowsWithoutEvents", func(t *testing.T) {
		// Create a workflow with no events
		noEventsWf := &store.WorkflowRun{
			WorkflowID:        "wf-no-events",
			RunID:             "run-no-events",
			ScriptID:          &currentScriptID,
			ScriptName:        "test_script.star",
			WorkflowName:      stringPtr("no_events"),
			ScriptSHA256:      currentHash,
			StartedAt:         now.Add(-15 * time.Minute),
			Status:            "RUNNING",
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: json.RawMessage(`{}`),
		}

		err := insertTestWorkflowRun(ctx, indexerStore, noEventsWf)
		if err != nil {
			t.Fatalf("Failed to insert no-events workflow: %v", err)
		}

		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{WorkflowStatus: "RUNNING", Page: 1, PageSize: 50})
		if err != nil {
			t.Fatalf("Failed to get running workflows: %v", err)
		}

		// Find the no-events workflow
		var noEventsResult *RunningWorkflowStatus
		for _, wf := range result.Workflows {
			if wf.WorkflowID == "wf-no-events" {
				noEventsResult = wf
				break
			}
		}

		if noEventsResult == nil {
			t.Fatal("Expected to find wf-no-events in results")
		}

		if noEventsResult.LatestFunctionName != nil {
			t.Errorf("Expected no latest function, got %v", *noEventsResult.LatestFunctionName)
		}
		if noEventsResult.LatestFunctionTimestamp != nil {
			t.Errorf("Expected no latest function timestamp, got %v", *noEventsResult.LatestFunctionTimestamp)
		}
	})

	// Test filtering
	t.Run("FilteringByScriptName", func(t *testing.T) {
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			ScriptName:     "test_script",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get filtered workflows: %v", err)
		}

		// Should find workflows for test_script.star but not different_script.star
		for _, wf := range result.Workflows {
			if !strings.Contains(wf.ScriptName, "test_script") {
				t.Errorf("Found unexpected script name in filtered results: %s", wf.ScriptName)
			}
		}
	})

	t.Run("FilteringByScriptTag", func(t *testing.T) {
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "main",
			ScriptTags:     []string{"gpu"},
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get tag-filtered workflows: %v", err)
		}

		if result.TotalCount != 1 {
			t.Fatalf("Expected total count of 1, got %d", result.TotalCount)
		}
		if len(result.Workflows) != 1 {
			t.Fatalf("Expected 1 workflow, got %d", len(result.Workflows))
		}
		if result.Workflows[0].WorkflowID != "wf-current" {
			t.Errorf("Expected wf-current, got %s", result.Workflows[0].WorkflowID)
		}
	})

	// test AND semantics on workflow runs script tag matching
	t.Run("FilteringByScriptTagsRequiresAllTags", func(t *testing.T) {
		// expect 1 workflow to match both maintenance & gpu tags
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "main",
			ScriptTags:     []string{"maintenance", "gpu"},
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get tag-filtered workflows: %v", err)
		}

		if result.TotalCount != 1 {
			t.Fatalf("Expected total count of 1, got %d", result.TotalCount)
		}
		if len(result.Workflows) != 1 {
			t.Fatalf("Expected 1 workflow, got %d", len(result.Workflows))
		}
		if result.Workflows[0].WorkflowID != "wf-current" {
			t.Errorf("Expected wf-current, got %s", result.Workflows[0].WorkflowID)
		}

		// expect 0 workflows to match both maintenance & legacy tags
		result, err = indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "main",
			ScriptTags:     []string{"maintenance", "legacy"},
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get tag-filtered workflows: %v", err)
		}
		if result.TotalCount != 0 {
			t.Fatalf("Expected total count of 0, got %d", result.TotalCount)
		}
		if len(result.Workflows) != 0 {
			t.Fatalf("Expected 0 workflows, got %d", len(result.Workflows))
		}
	})

	// Test filtering by version status
	t.Run("FilteringByVersionStatus", func(t *testing.T) {
		// Filter for behind versions
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			VersionStatus:  "behind",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get behind workflows: %v", err)
		}

		for _, wf := range result.Workflows {
			if !wf.IsBehindLatest() {
				t.Errorf("Found non-behind workflow in behind filter: %s", wf.WorkflowID)
			}
		}

		// Filter for current versions
		result, err = indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			VersionStatus:  "current",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get current workflows: %v", err)
		}

		for _, wf := range result.Workflows {
			if !wf.IsCurrentVersion() {
				t.Errorf("Found non-current workflow in current filter: %s", wf.WorkflowID)
			}
		}
	})

	// Test pagination
	t.Run("Pagination", func(t *testing.T) {
		// Get first page with page size 2
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{WorkflowStatus: "RUNNING", Page: 1, PageSize: 2})
		if err != nil {
			t.Fatalf("Failed to get first page: %v", err)
		}

		if len(result.Workflows) != 2 {
			t.Errorf("Expected 2 workflows on first page, got %d", len(result.Workflows))
		}

		// Get second page
		result2, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{WorkflowStatus: "RUNNING", Page: 2, PageSize: 2})
		if err != nil {
			t.Fatalf("Failed to get second page: %v", err)
		}

		// Should have remaining workflows
		if len(result2.Workflows) == 0 {
			t.Error("Expected workflows on second page")
		}

		// Verify no overlap between pages
		for _, wf1 := range result.Workflows {
			for _, wf2 := range result2.Workflows {
				if wf1.WorkflowID == wf2.WorkflowID {
					t.Errorf("Found duplicate workflow %s across pages", wf1.WorkflowID)
				}
			}
		}
	})

	// Test filtering by workflow status
	t.Run("FilteringByWorkflowStatus", func(t *testing.T) {
		// Filter for completed workflows
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "COMPLETED",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get completed workflows: %v", err)
		}

		// Should find the completed workflow we created
		if result.TotalCount == 0 {
			t.Error("Expected to find completed workflows")
		}

		for _, wf := range result.Workflows {
			// Note: the query joins with script_workflow_runs, so we check the database status
			// The actual status verification happens in the database query
			if wf.WorkflowID == "wf-latest" {
				// This should be the completed workflow we created
				break
			}
		}
	})

	// Test filtering by workflow name
	t.Run("FilteringByWorkflowName", func(t *testing.T) {
		// Filter for workflows with "main" in the name
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "main",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get workflows with 'main' in name: %v", err)
		}

		// Should find workflows with "main" in workflow_name
		for _, wf := range result.Workflows {
			if wf.WorkflowName == nil || !strings.Contains(strings.ToLower(*wf.WorkflowName), "main") {
				t.Errorf("Workflow %s should have 'main' in name, got: %v", wf.WorkflowID, wf.WorkflowName)
			}
		}

		// Test case insensitive filtering
		result2, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "MAIN", // uppercase
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to get workflows with 'MAIN' in name: %v", err)
		}

		// Should return the same results as lowercase
		if len(result.Workflows) != len(result2.Workflows) {
			t.Errorf("Case insensitive filtering failed: got %d results for 'main' vs %d for 'MAIN'",
				len(result.Workflows), len(result2.Workflows))
		}
	})

	// Test filtering by latest function name
	t.Run("FilteringByLatestFunction", func(t *testing.T) {
		// wf-current's latest function is "process_data"
		result, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			LatestFunction: "process_data",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to filter by latest function: %v", err)
		}

		if len(result.Workflows) != 1 {
			t.Fatalf("Expected 1 workflow with latest function 'process_data', got %d", len(result.Workflows))
		}
		if result.Workflows[0].WorkflowID != "wf-current" {
			t.Errorf("Expected wf-current, got %s", result.Workflows[0].WorkflowID)
		}

		// Partial match: "old" should match wf-behind's "old_function"
		result2, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			LatestFunction: "old",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to filter by partial latest function: %v", err)
		}

		if len(result2.Workflows) != 1 {
			t.Fatalf("Expected 1 workflow matching 'old', got %d", len(result2.Workflows))
		}
		if result2.Workflows[0].WorkflowID != "wf-behind" {
			t.Errorf("Expected wf-behind, got %s", result2.Workflows[0].WorkflowID)
		}

		// Case insensitive: "PROCESS_DATA" should match "process_data"
		result3, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			LatestFunction: "PROCESS_DATA",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to filter by uppercase latest function: %v", err)
		}

		if len(result3.Workflows) != len(result.Workflows) {
			t.Errorf("Case insensitive filtering failed: 'process_data' returned %d, 'PROCESS_DATA' returned %d",
				len(result.Workflows), len(result3.Workflows))
		}

		// No match: filter that doesn't match any latest function
		result4, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			LatestFunction: "nonexistent_function",
			Page:           1,
			PageSize:       50,
		})
		if err != nil {
			t.Fatalf("Failed to filter by nonexistent latest function: %v", err)
		}

		if len(result4.Workflows) != 0 {
			t.Errorf("Expected 0 workflows for nonexistent function, got %d", len(result4.Workflows))
		}
	})
}

func TestRunningWorkflowStatus_LatestFunctionCall(t *testing.T) {
	t.Run("WithEventData", func(t *testing.T) {
		// Create test function call event data
		functionCall := scriptworkflow.FunctionCallEvent{
			SequenceID: 1,
			Type:       "FunctionCall",
			Details: scriptworkflow.FunctionCallDetails{
				FunctionName: "advanced_validate",
				Args:         []any{"arg1", 42},
				Kwargs:       map[string]any{"nodes": "dgx-01", "timeout": 300},
			},
		}

		eventData, err := json.Marshal(functionCall)
		if err != nil {
			t.Fatalf("Failed to marshal function call event: %v", err)
		}

		status := &RunningWorkflowStatus{
			WorkflowID:              "test-workflow",
			RunID:                   "test-run",
			LatestFunctionName:      stringPtr("advanced_validate"),
			LatestFunctionEventData: eventData,
		}

		result := status.LatestFunctionCall()

		// Should contain function name and some arguments
		if !strings.Contains(result, "advanced_validate") {
			t.Errorf("Expected function name in result, got: %s", result)
		}
		if !strings.Contains(result, "nodes=") {
			t.Errorf("Expected kwargs in result, got: %s", result)
		}
		// Note: timeout may be truncated due to 3-arg limit, so check for truncation indicator
		if !strings.Contains(result, "...") && !strings.Contains(result, "timeout=") {
			t.Errorf("Expected either timeout kwarg or truncation in result, got: %s", result)
		}

		// Should be properly formatted
		if !strings.HasPrefix(result, "advanced_validate(") {
			t.Errorf("Expected proper function call format, got: %s", result)
		}
		if !strings.HasSuffix(result, ")") && !strings.HasSuffix(result, "...)") {
			t.Errorf("Expected proper function call ending, got: %s", result)
		}

		t.Logf("Function call formatted as: %s", result)
	})

	t.Run("WithoutEventData", func(t *testing.T) {
		status := &RunningWorkflowStatus{
			WorkflowID:         "test-workflow",
			LatestFunctionName: stringPtr("some_function"),
		}

		result := status.LatestFunctionCall()
		expected := "some_function(...)"

		if result != expected {
			t.Errorf("Expected %s, got %s", expected, result)
		}
	})

	t.Run("NoFunctionRecorded", func(t *testing.T) {
		status := &RunningWorkflowStatus{
			WorkflowID: "test-workflow",
		}

		result := status.LatestFunctionCall()
		expected := "No functions recorded"

		if result != expected {
			t.Errorf("Expected %s, got %s", expected, result)
		}
	})
}

func TestStore_GetRunsToIndex_ExpiredWorkflows(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	now := time.Now()
	analyzedRecently := now.Add(-5 * time.Minute)
	analyzedLongAgo := now.Add(-50 * time.Minute)

	// Test workflows with various scenarios (workflows purged from Temporal, will be marked EXPIRED)
	workflows := []*store.WorkflowRun{
		// 1. RUNNING with "not found" error and max retries - SHOULD be selected (will be marked EXPIRED)
		{
			WorkflowID:       "wf-running-expired",
			RunID:            "run-1",
			ScriptName:       "test.star",
			Status:           "RUNNING",
			StartedAt:        now.Add(-30 * time.Minute),
			IndexingError:    stringPtr("workflow execution not found"),
			IndexingRetries:  indexer.MaxRetryAttempts,
			LastAnalyzedAt:   &analyzedRecently,
			IndexedByVersion: indexer.IndexerVersion,
		},
		// 2. TERMINATED with "not found" error and max retries - SHOULD be selected (will keep TERMINATED status)
		// completed_at > last_analyzed_at so it meets the staleness condition
		{
			WorkflowID:       "wf-terminated-expired",
			RunID:            "run-2",
			ScriptName:       "test.star",
			Status:           "TERMINATED",
			StartedAt:        now.Add(-60 * time.Minute),
			CompletedAt:      timePtr(now.Add(-10 * time.Minute)),
			IndexingError:    stringPtr("temporal: workflow not found"),
			IndexingRetries:  indexer.MaxRetryAttempts,
			LastAnalyzedAt:   &analyzedLongAgo, // analyzed before completion
			IndexedByVersion: indexer.IndexerVersion,
		},
		// 3. COMPLETED with "not found" error and max retries - SHOULD be selected (will keep COMPLETED status)
		// completed_at > last_analyzed_at so it meets the staleness condition
		{
			WorkflowID:       "wf-completed-expired",
			RunID:            "run-3",
			ScriptName:       "test.star",
			Status:           "COMPLETED",
			StartedAt:        now.Add(-60 * time.Minute),
			CompletedAt:      timePtr(now.Add(-8 * time.Minute)),
			IndexingError:    stringPtr("workflow execution not found in Temporal"),
			IndexingRetries:  indexer.MaxRetryAttempts,
			LastAnalyzedAt:   &analyzedLongAgo, // analyzed before completion
			IndexedByVersion: indexer.IndexerVersion,
		},
		// 4. RUNNING with other error and max retries - should NOT be selected
		{
			WorkflowID:       "wf-timeout-error",
			RunID:            "run-4",
			ScriptName:       "test.star",
			Status:           "RUNNING",
			StartedAt:        now.Add(-25 * time.Minute),
			IndexingError:    stringPtr("connection timeout"),
			IndexingRetries:  indexer.MaxRetryAttempts,
			LastAnalyzedAt:   &analyzedRecently,
			IndexedByVersion: indexer.IndexerVersion,
		},
		// 5. TERMINATED with "not found" error, already analyzed AFTER completion - should NOT be selected
		// last_analyzed_at > completed_at means we already captured the final state
		{
			WorkflowID:       "wf-terminated-already-analyzed",
			RunID:            "run-6",
			ScriptName:       "test.star",
			Status:           "TERMINATED",
			StartedAt:        now.Add(-60 * time.Minute),
			CompletedAt:      timePtr(now.Add(-50 * time.Minute)), // Completed 50 min ago
			IndexingError:    stringPtr("workflow execution not found"),
			IndexingRetries:  indexer.MaxRetryAttempts,
			LastAnalyzedAt:   &analyzedRecently, // Analyzed 5 min ago (AFTER completion!)
			IndexedByVersion: indexer.IndexerVersion,
		},
	}

	// Insert all workflows
	for _, wf := range workflows {
		wf.ExecutionMetadata = json.RawMessage(`{}`)
		if err = insertTestWorkflowRun(ctx, indexerStore, wf); err != nil {
			t.Fatalf("Failed to insert workflow %s: %v", wf.WorkflowID, err)
		}
	}

	// Get workflows to index
	runs, err := indexerStore.GetRunsToIndex(ctx, 10, time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("Failed to get runs to index: %v", err)
	}

	// Check which workflows were selected
	selected := make(map[string]bool)
	for _, run := range runs {
		selected[run.WorkflowID] = true
	}

	// Verify expectations
	testCases := []struct {
		workflowID   string
		shouldSelect bool
		reason       string
	}{
		{"wf-running-expired", true, "RUNNING with 'not found' error should be selected (will be marked EXPIRED)"},
		{"wf-terminated-expired", true, "TERMINATED with 'not found' error should be selected (will keep terminal status)"},
		{"wf-completed-expired", true, "COMPLETED with 'not found' error should be selected (will keep terminal status)"},
		{"wf-timeout-error", false, "Other errors at max retries should NOT be selected"},
		{"wf-terminated-already-analyzed", false, "TERMINATED already analyzed after completion should NOT be selected"},
	}

	for _, tc := range testCases {
		if selected[tc.workflowID] != tc.shouldSelect {
			if tc.shouldSelect {
				t.Errorf("%s was NOT selected: %s", tc.workflowID, tc.reason)
			} else {
				t.Errorf("%s WAS selected: %s", tc.workflowID, tc.reason)
			}
		}
	}

	// Log for debugging
	t.Logf("Selected %d workflows out of %d total", len(runs), len(workflows))
	for _, run := range runs {
		t.Logf("  - %s (status=%s, error=%v, retries=%d)",
			run.WorkflowID, run.Status, run.IndexingError, run.IndexingRetries)
	}
}

func TestStore_TenantFiltering_GetWorkflowRuns(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	// Create scripts for each tenant so UpdateRun resolves tenant
	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "script-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "script-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	// Insert workflow runs for tenant A
	runA := &store.WorkflowRun{
		WorkflowID:        "wf-tenant-a",
		RunID:             "run-a-1",
		ScriptID:          &scriptA.ID,
		ScriptName:        "script-a.star",
		ScriptSHA256:      scriptA.ContentsSHA256,
		WorkflowName:      stringPtr("main"),
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         time.Now().Add(-2 * time.Hour),
		Status:            "COMPLETED",
		CompletedAt:       timePtr(time.Now().Add(-time.Hour)),
		LastAnalyzedAt:    timePtr(time.Now()),
		IndexedByVersion:  indexer.IndexerVersion,
	}
	err = insertTestWorkflowRun(ctx, indexerStore, runA)
	if err != nil {
		t.Fatalf("Failed to insert run A: %v", err)
	}

	// Insert workflow runs for tenant B
	runB := &store.WorkflowRun{
		WorkflowID:        "wf-tenant-b",
		RunID:             "run-b-1",
		ScriptID:          &scriptB.ID,
		ScriptName:        "script-b.star",
		ScriptSHA256:      scriptB.ContentsSHA256,
		WorkflowName:      stringPtr("main"),
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         time.Now().Add(-2 * time.Hour),
		Status:            "COMPLETED",
		CompletedAt:       timePtr(time.Now().Add(-time.Hour)),
		LastAnalyzedAt:    timePtr(time.Now()),
		IndexedByVersion:  indexer.IndexerVersion,
	}
	err = insertTestWorkflowRun(ctx, indexerStore, runB)
	if err != nil {
		t.Fatalf("Failed to insert run B: %v", err)
	}

	// Query with tenant A context: should only see tenant A's workflow
	resultA, err := indexerStore.GetWorkflowRuns(ctxA, WorkflowRunsOptions{PageSize: 50, Page: 1})
	if err != nil {
		t.Fatalf("Failed to get workflow runs for tenant A: %v", err)
	}
	if resultA.TotalCount != 1 {
		t.Errorf("Expected 1 workflow for tenant A, got %d", resultA.TotalCount)
	}
	if resultA.TotalCount == 1 && resultA.Workflows[0].WorkflowID != "wf-tenant-a" {
		t.Errorf("Expected workflow wf-tenant-a, got %s", resultA.Workflows[0].WorkflowID)
	}

	// Query with tenant B context: should only see tenant B's workflow
	resultB, err := indexerStore.GetWorkflowRuns(ctxB, WorkflowRunsOptions{PageSize: 50, Page: 1})
	if err != nil {
		t.Fatalf("Failed to get workflow runs for tenant B: %v", err)
	}
	if resultB.TotalCount != 1 {
		t.Errorf("Expected 1 workflow for tenant B, got %d", resultB.TotalCount)
	}
	if resultB.TotalCount == 1 && resultB.Workflows[0].WorkflowID != "wf-tenant-b" {
		t.Errorf("Expected workflow wf-tenant-b, got %s", resultB.Workflows[0].WorkflowID)
	}

	// Nil context resolves to default tenant, so it should not see tenant A/B workflows.
	resultAll, err := indexerStore.GetWorkflowRuns(ctx, WorkflowRunsOptions{PageSize: 50, Page: 1})
	if err != nil {
		t.Fatalf("Failed to get workflow runs without tenant: %v", err)
	}
	if resultAll.TotalCount != 0 {
		t.Errorf("Expected 0 workflows for default-tenant fallback, got %d", resultAll.TotalCount)
	}
}

func TestStore_TenantFiltering_GetRecentRuns(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "recent-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "recent-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	for i, scriptInfo := range []struct {
		wfID     string
		scriptID *uuid.UUID
		name     string
	}{
		{"wf-recent-a", &scriptA.ID, "recent-a.star"},
		{"wf-recent-b", &scriptB.ID, "recent-b.star"},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        scriptInfo.wfID,
			RunID:             "run-1",
			ScriptID:          scriptInfo.scriptID,
			ScriptName:        scriptInfo.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Duration(i) * time.Hour),
			Status:            "COMPLETED",
			CompletedAt:       timePtr(time.Now()),
			LastAnalyzedAt:    timePtr(time.Now()),
			IndexedByVersion:  indexer.IndexerVersion,
		}
		err = insertTestWorkflowRun(ctx, indexerStore, run)
		if err != nil {
			t.Fatalf("Failed to insert run %s: %v", scriptInfo.wfID, err)
		}
	}

	// Tenant A should see only its run
	runsA, err := indexerStore.GetRecentRuns(ctxA, 10)
	if err != nil {
		t.Fatalf("Failed to get recent runs for tenant A: %v", err)
	}
	if len(runsA) != 1 {
		t.Errorf("Expected 1 recent run for tenant A, got %d", len(runsA))
	} else if runsA[0].WorkflowID != "wf-recent-a" {
		t.Errorf("Expected wf-recent-a, got %s", runsA[0].WorkflowID)
	}

	// Nil context resolves to default tenant, so it should not see tenant A/B runs.
	runsAll, err := indexerStore.GetRecentRuns(ctx, 10)
	if err != nil {
		t.Fatalf("Failed to get recent runs without tenant: %v", err)
	}
	if len(runsAll) != 0 {
		t.Errorf("Expected 0 recent runs for default-tenant fallback, got %d", len(runsAll))
	}

	// Tenant B should see only its run
	runsB, err := indexerStore.GetRecentRuns(ctxB, 10)
	if err != nil {
		t.Fatalf("Failed to get recent runs for tenant B: %v", err)
	}
	if len(runsB) != 1 {
		t.Errorf("Expected 1 recent run for tenant B, got %d", len(runsB))
	} else if runsB[0].WorkflowID != "wf-recent-b" {
		t.Errorf("Expected wf-recent-b, got %s", runsB[0].WorkflowID)
	}
}

func TestStore_GetRunsToIndex_ReturnsAllTenants(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "indexable-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "indexable-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	// Insert runs that need indexing (no LastAnalyzedAt) for different tenants
	for _, info := range []struct {
		wfID     string
		scriptID *uuid.UUID
		name     string
	}{
		{"indexable-wf-a", &scriptA.ID, "indexable-a.star"},
		{"indexable-wf-b", &scriptB.ID, "indexable-b.star"},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        info.wfID,
			RunID:             "run-1",
			ScriptID:          info.scriptID,
			ScriptName:        info.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Hour),
			Status:            "RUNNING",
			IndexedByVersion:  indexer.IndexerVersion,
		}
		err = insertTestWorkflowRun(ctx, indexerStore, run)
		if err != nil {
			t.Fatalf("Failed to insert run %s: %v", info.wfID, err)
		}
	}

	// GetRunsToIndex should return runs from ALL tenants (no tenant filtering)
	runs, err := indexerStore.GetRunsToIndex(ctx, 100, time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("Failed to get runs to index: %v", err)
	}
	if len(runs) < 2 {
		t.Errorf("Expected at least 2 runs to index across tenants, got %d", len(runs))
	}
}

func TestRunsToIndexQuery_UsesCandidateIndex(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.NewMaestroTestDB(t)

	// SET LOCAL keeps the planner knob inside this transaction so it
	// can't ride a pooled connection into another test.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	// The empty table is too small for the planner to prefer an index on
	// cost; this asserts eligibility, not choice.
	if _, err = tx.Exec(ctx, "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "EXPLAIN "+runsToIndexQuery, pgx.NamedArgs{
		"limit":                   10,
		"max_retries":             indexer.MaxRetryAttempts,
		"running_cooldown_cutoff": time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if joined := strings.Join(plan, "\n"); !strings.Contains(joined, "idx_script_workflow_runs_index_candidates") {
		t.Fatalf("plan does not use idx_script_workflow_runs_index_candidates:\n%s", joined)
	}
}

func TestStore_TenantFiltering_GetWorkflowEvents(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "events-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "events-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	// Insert runs and events for both tenants
	for _, info := range []struct {
		wfID     string
		scriptID *uuid.UUID
		name     string
	}{
		{"events-wf-a", &scriptA.ID, "events-a.star"},
		{"events-wf-b", &scriptB.ID, "events-b.star"},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        info.wfID,
			RunID:             "run-1",
			ScriptID:          info.scriptID,
			ScriptName:        info.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Hour),
			Status:            "COMPLETED",
			CompletedAt:       timePtr(time.Now()),
			LastAnalyzedAt:    timePtr(time.Now()),
			IndexedByVersion:  indexer.IndexerVersion,
		}
		err = insertTestWorkflowRun(ctx, indexerStore, run)
		if err != nil {
			t.Fatalf("Failed to insert run %s: %v", info.wfID, err)
		}

		event := scriptworkflow.NewFunctionCallEvent("test_fn", nil, nil, "test.star:1")
		event.SetSequenceID(1)
		event.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: time.Now()})
		err = indexerStore.BulkInsertNewEvents(ctx, run.ID, analysisLogForEvents(t, []scriptworkflow.Event{event}))
		if err != nil {
			t.Fatalf("Failed to insert events for %s: %v", info.wfID, err)
		}
	}

	// Tenant A should only see events from its workflow
	eventsA, err := indexerStore.GetWorkflowEvents(ctxA, "events-wf-a", "run-1")
	if err != nil {
		t.Fatalf("Failed to get events for tenant A: %v", err)
	}
	if len(eventsA) != 1 {
		t.Errorf("Expected 1 event for tenant A's workflow, got %d", len(eventsA))
	}

	// Tenant A should not see tenant B's events
	eventsAB, err := indexerStore.GetWorkflowEvents(ctxA, "events-wf-b", "run-1")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if len(eventsAB) != 0 {
		t.Errorf("Expected 0 events for cross-tenant lookup, got %d", len(eventsAB))
	}

	// Tenant B should see its own events
	eventsB, err := indexerStore.GetWorkflowEvents(ctxB, "events-wf-b", "run-1")
	if err != nil {
		t.Fatalf("Failed to get events for tenant B: %v", err)
	}
	if len(eventsB) != 1 {
		t.Errorf("Expected 1 event for tenant B's workflow, got %d", len(eventsB))
	}

	// Nil context resolves to default tenant, so it should not see tenant A's events.
	eventsAll, err := indexerStore.GetWorkflowEvents(ctx, "events-wf-a", "run-1")
	if err != nil {
		t.Fatalf("Failed to get events without tenant: %v", err)
	}
	if len(eventsAll) != 0 {
		t.Errorf("Expected 0 events for default-tenant fallback, got %d", len(eventsAll))
	}
}

func TestStore_TenantFiltering_GetModuleFunctionStats(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "stats-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "stats-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	now := time.Now()

	// Insert workflow run + events for tenant A
	runA := &store.WorkflowRun{
		WorkflowID:        "stats-wf-a",
		RunID:             "run-1",
		ScriptID:          &scriptA.ID,
		ScriptName:        "stats-a.star",
		ScriptSHA256:      scriptA.ContentsSHA256,
		WorkflowName:      stringPtr("main"),
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         now.Add(-time.Hour),
		Status:            "COMPLETED",
		CompletedAt:       timePtr(now),
		LastAnalyzedAt:    timePtr(now),
		IndexedByVersion:  indexer.IndexerVersion,
	}
	err = insertTestWorkflowRun(ctx, indexerStore, runA)
	if err != nil {
		t.Fatalf("Failed to insert run A: %v", err)
	}

	callA := scriptworkflow.NewFunctionCallEvent("modA.funcA", nil, nil, "a.star:1")
	callA.SetSequenceID(1)
	callA.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-30 * time.Minute)})
	retA := scriptworkflow.NewFunctionReturnEvent("modA.funcA", nil)
	retA.SetSequenceID(2)
	retA.Details.FunctionCallSequenceID = 1
	retA.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-29 * time.Minute)})
	err = indexerStore.BulkInsertNewEvents(ctx, runA.ID, analysisLogForEvents(t, []scriptworkflow.Event{callA, retA}))
	if err != nil {
		t.Fatalf("Failed to insert events for A: %v", err)
	}

	// Insert workflow run + events for tenant B
	runB := &store.WorkflowRun{
		WorkflowID:        "stats-wf-b",
		RunID:             "run-1",
		ScriptID:          &scriptB.ID,
		ScriptName:        "stats-b.star",
		ScriptSHA256:      scriptB.ContentsSHA256,
		WorkflowName:      stringPtr("main"),
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         now.Add(-time.Hour),
		Status:            "COMPLETED",
		CompletedAt:       timePtr(now),
		LastAnalyzedAt:    timePtr(now),
		IndexedByVersion:  indexer.IndexerVersion,
	}
	err = insertTestWorkflowRun(ctx, indexerStore, runB)
	if err != nil {
		t.Fatalf("Failed to insert run B: %v", err)
	}

	callB := scriptworkflow.NewFunctionCallEvent("modB.funcB", nil, nil, "b.star:1")
	callB.SetSequenceID(1)
	callB.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-30 * time.Minute)})
	retB := scriptworkflow.NewFunctionReturnEvent("modB.funcB", nil)
	retB.SetSequenceID(2)
	retB.Details.FunctionCallSequenceID = 1
	retB.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-29 * time.Minute)})
	err = indexerStore.BulkInsertNewEvents(ctx, runB.ID, analysisLogForEvents(t, []scriptworkflow.Event{callB, retB}))
	if err != nil {
		t.Fatalf("Failed to insert events for B: %v", err)
	}

	// Tenant A should only see modA.funcA
	statsA, err := indexerStore.GetModuleFunctionStats(ctxA, 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get stats for tenant A: %v", err)
	}
	if len(statsA) != 1 {
		t.Errorf("Expected 1 function stat for tenant A, got %d", len(statsA))
	} else if statsA[0].FunctionName != "modA.funcA" {
		t.Errorf("Expected modA.funcA for tenant A, got %s", statsA[0].FunctionName)
	}

	// Tenant B should only see modB.funcB
	statsB, err := indexerStore.GetModuleFunctionStats(ctxB, 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get stats for tenant B: %v", err)
	}
	if len(statsB) != 1 {
		t.Errorf("Expected 1 function stat for tenant B, got %d", len(statsB))
	} else if statsB[0].FunctionName != "modB.funcB" {
		t.Errorf("Expected modB.funcB for tenant B, got %s", statsB[0].FunctionName)
	}

	// Nil context resolves to default tenant, so it should not see tenant A/B stats.
	statsAll, err := indexerStore.GetModuleFunctionStats(ctx, 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get stats without tenant: %v", err)
	}
	if len(statsAll) != 0 {
		t.Errorf("Expected 0 function stats for default-tenant fallback, got %d", len(statsAll))
	}
}

func TestStore_TenantFiltering_GetFunctionErrors(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "errs-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "errs-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	now := time.Now()

	// Insert workflow run + error events for tenant A
	runA := &store.WorkflowRun{
		WorkflowID:        "errs-wf-a",
		RunID:             "run-1",
		ScriptID:          &scriptA.ID,
		ScriptName:        "errs-a.star",
		ScriptSHA256:      scriptA.ContentsSHA256,
		WorkflowName:      stringPtr("main"),
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         now.Add(-time.Hour),
		Status:            "COMPLETED",
		CompletedAt:       timePtr(now),
		LastAnalyzedAt:    timePtr(now),
		IndexedByVersion:  indexer.IndexerVersion,
	}
	err = insertTestWorkflowRun(ctx, indexerStore, runA)
	if err != nil {
		t.Fatalf("Failed to insert run A: %v", err)
	}

	callA := scriptworkflow.NewFunctionCallEvent("shared.failing_fn", nil, nil, "a.star:1")
	callA.SetSequenceID(1)
	callA.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-30 * time.Minute)})
	errA := scriptworkflow.NewFunctionErrorEvent("shared.failing_fn", "tenant A error")
	errA.SetSequenceID(2)
	errA.Details.FunctionCallSequenceID = 1
	errA.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-29 * time.Minute)})
	err = indexerStore.BulkInsertNewEvents(ctx, runA.ID, analysisLogForEvents(t, []scriptworkflow.Event{callA, errA}))
	if err != nil {
		t.Fatalf("Failed to insert events for A: %v", err)
	}

	// Insert workflow run + error events for tenant B
	runB := &store.WorkflowRun{
		WorkflowID:        "errs-wf-b",
		RunID:             "run-1",
		ScriptID:          &scriptB.ID,
		ScriptName:        "errs-b.star",
		ScriptSHA256:      scriptB.ContentsSHA256,
		WorkflowName:      stringPtr("main"),
		ExecutionMetadata: json.RawMessage(`{}`),
		StartedAt:         now.Add(-time.Hour),
		Status:            "COMPLETED",
		CompletedAt:       timePtr(now),
		LastAnalyzedAt:    timePtr(now),
		IndexedByVersion:  indexer.IndexerVersion,
	}
	err = insertTestWorkflowRun(ctx, indexerStore, runB)
	if err != nil {
		t.Fatalf("Failed to insert run B: %v", err)
	}

	callB := scriptworkflow.NewFunctionCallEvent("shared.failing_fn", nil, nil, "b.star:1")
	callB.SetSequenceID(1)
	callB.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-30 * time.Minute)})
	errB := scriptworkflow.NewFunctionErrorEvent("shared.failing_fn", "tenant B error")
	errB.SetSequenceID(2)
	errB.Details.FunctionCallSequenceID = 1
	errB.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: now.Add(-29 * time.Minute)})
	err = indexerStore.BulkInsertNewEvents(ctx, runB.ID, analysisLogForEvents(t, []scriptworkflow.Event{callB, errB}))
	if err != nil {
		t.Fatalf("Failed to insert events for B: %v", err)
	}

	// Tenant A should only see tenant A's error
	errsA, err := indexerStore.GetFunctionErrors(ctxA, "shared.failing_fn", 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get errors for tenant A: %v", err)
	}
	if len(errsA) != 1 {
		t.Errorf("Expected 1 error for tenant A, got %d", len(errsA))
	} else if errsA[0].ErrorMessage != "tenant A error" {
		t.Errorf("Expected 'tenant A error', got %q", errsA[0].ErrorMessage)
	}

	// Tenant B should only see tenant B's error
	errsB, err := indexerStore.GetFunctionErrors(ctxB, "shared.failing_fn", 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get errors for tenant B: %v", err)
	}
	if len(errsB) != 1 {
		t.Errorf("Expected 1 error for tenant B, got %d", len(errsB))
	} else if errsB[0].ErrorMessage != "tenant B error" {
		t.Errorf("Expected 'tenant B error', got %q", errsB[0].ErrorMessage)
	}

	// Nil context resolves to default tenant, so it should not see tenant A/B errors.
	errsAll, err := indexerStore.GetFunctionErrors(ctx, "shared.failing_fn", 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get errors without tenant: %v", err)
	}
	if len(errsAll) != 0 {
		t.Errorf("Expected 0 errors for default-tenant fallback, got %d", len(errsAll))
	}
}

// Helper functions for test data
func stringPtr(s string) *string {
	return &s
}

func timePtr(t time.Time) *time.Time {
	return &t
}
