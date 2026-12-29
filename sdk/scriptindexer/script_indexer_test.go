// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservicepb "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalindexer"
)

// TestGetRunsToIndexComprehensive tests all scenarios for GetRunsToIndex
func TestGetRunsToIndexComprehensive(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	now := time.Now()
	oneHourAgo := now.Add(-time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)
	threeHoursAgo := now.Add(-3 * time.Hour)

	// Test data setup
	testCases := []struct {
		name             string
		workflowID       string
		status           string
		startedAt        time.Time
		completedAt      *time.Time
		lastAnalyzedAt   *time.Time
		indexingError    string
		indexingRetries  int
		shouldBeReturned bool
		expectedPriority int // Lower = higher priority
	}{
		// Never analyzed workflows
		{
			name:             "never_analyzed_completed",
			workflowID:       "wf-never-analyzed-1",
			status:           "COMPLETED",
			startedAt:        threeHoursAgo,
			completedAt:      &twoHoursAgo,
			lastAnalyzedAt:   nil,
			shouldBeReturned: true,
			expectedPriority: 2, // Terminal + never analyzed
		},
		{
			name:             "never_analyzed_running",
			workflowID:       "wf-never-analyzed-2",
			status:           "RUNNING",
			startedAt:        twoHoursAgo,
			completedAt:      nil,
			lastAnalyzedAt:   nil,
			shouldBeReturned: true,
			expectedPriority: 1, // Running workflows get highest priority
		},

		// Currently running workflows (always need updates)
		{
			name:             "running_previously_analyzed",
			workflowID:       "wf-running-1",
			status:           "RUNNING",
			startedAt:        twoHoursAgo,
			completedAt:      nil,
			lastAnalyzedAt:   &oneHourAgo,
			shouldBeReturned: true,
			expectedPriority: 1, // Running workflows get highest priority
		},
		{
			name:             "running_long_time",
			workflowID:       "wf-running-2",
			status:           "RUNNING",
			startedAt:        threeHoursAgo,
			completedAt:      nil,
			lastAnalyzedAt:   &twoHoursAgo,
			shouldBeReturned: true,
			expectedPriority: 1, // Running workflows get highest priority
		},

		// Terminal workflows completed after last analysis
		{
			name:             "completed_after_analysis",
			workflowID:       "wf-completed-after",
			status:           "COMPLETED",
			startedAt:        threeHoursAgo,
			completedAt:      &oneHourAgo,  // Completed after last analysis
			lastAnalyzedAt:   &twoHoursAgo, // Analyzed before completion
			shouldBeReturned: true,
			expectedPriority: 2, // Terminal workflows needing final analysis
		},
		{
			name:             "failed_after_analysis",
			workflowID:       "wf-failed-after",
			status:           "FAILED",
			startedAt:        threeHoursAgo,
			completedAt:      &oneHourAgo,
			lastAnalyzedAt:   &twoHoursAgo,
			shouldBeReturned: true,
			expectedPriority: 2,
		},
		{
			name:             "terminated_after_analysis",
			workflowID:       "wf-terminated-after",
			status:           "TERMINATED",
			startedAt:        threeHoursAgo,
			completedAt:      &oneHourAgo,
			lastAnalyzedAt:   &twoHoursAgo,
			shouldBeReturned: true,
			expectedPriority: 2,
		},

		// Workflows that should NOT be returned
		{
			name:             "completed_analyzed_after_completion",
			workflowID:       "wf-completed-done",
			status:           "COMPLETED",
			startedAt:        threeHoursAgo,
			completedAt:      &twoHoursAgo,
			lastAnalyzedAt:   &oneHourAgo, // Analyzed after completion
			shouldBeReturned: false,
			expectedPriority: 999,
		},
		{
			name:             "indexing_error_max_retries",
			workflowID:       "wf-error",
			status:           "COMPLETED",
			startedAt:        threeHoursAgo,
			completedAt:      &twoHoursAgo,
			lastAnalyzedAt:   nil,
			indexingError:    "repeated indexing failure",
			indexingRetries:  3,     // Exceeded max retries
			shouldBeReturned: false, // Should be excluded due to max retries exceeded
			expectedPriority: 999,
		},
		{
			name:             "failed_analyzed_after_completion",
			workflowID:       "wf-failed-done",
			status:           "FAILED",
			startedAt:        threeHoursAgo,
			completedAt:      &twoHoursAgo,
			lastAnalyzedAt:   &oneHourAgo,
			shouldBeReturned: false,
			expectedPriority: 999,
		},
	}

	// Insert test workflows
	for _, tc := range testCases {
		run := &store.WorkflowRun{
			WorkflowID:        tc.workflowID,
			RunID:             "run-1",
			ScriptName:        "test-script.star",
			Status:            tc.status,
			StartedAt:         tc.startedAt,
			CompletedAt:       tc.completedAt,
			LastAnalyzedAt:    tc.lastAnalyzedAt,
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
			IndexingRetries:   tc.indexingRetries,
		}
		if tc.indexingError != "" {
			run.IndexingError = &tc.indexingError
		}

		err := insertTestWorkflowRun(ctx, indexerStore, run)
		if err != nil {
			t.Fatalf("Failed to insert test workflow %s: %v", tc.name, err)
		}
	}

	t.Run("GetRunsToIndex_returns_correct_workflows", func(t *testing.T) {
		// Get runs to index with high limit to see all results
		runsToIndex, err := indexerStore.GetRunsToIndex(ctx, 100, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index: %v", err)
		}

		// Create map for easy lookup
		returnedWorkflows := make(map[string]bool)
		for _, run := range runsToIndex {
			returnedWorkflows[run.WorkflowID] = true
		}

		// Verify each test case
		for _, tc := range testCases {
			isReturned := returnedWorkflows[tc.workflowID]
			if isReturned != tc.shouldBeReturned {
				t.Errorf("Test case %s: expected returned=%t, got returned=%t",
					tc.name, tc.shouldBeReturned, isReturned)
			}
		}
	})

	t.Run("GetRunsToIndex_respects_limit", func(t *testing.T) {
		// Test with small limit
		limitedRuns, err := indexerStore.GetRunsToIndex(ctx, 3, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get limited runs to index: %v", err)
		}

		if len(limitedRuns) > 3 {
			t.Errorf("Expected at most 3 results, got %d", len(limitedRuns))
		}

		// Should prioritize RUNNING workflows
		runningCount := 0
		for _, run := range limitedRuns {
			if run.Status == "RUNNING" {
				runningCount++
			}
		}

		// We have 2 RUNNING workflows in test data, so should see both if limit >= 2
		if len(limitedRuns) >= 2 && runningCount < 2 {
			t.Errorf("Expected 2 RUNNING workflows in limited results, got %d", runningCount)
		}
	})
}

// TestGetRunsToIndexNeverAnalyzedScenarios tests specific never-analyzed scenarios
func TestGetRunsToIndexNeverAnalyzedScenarios(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	now := time.Now()
	oneHourAgo := now.Add(-time.Hour)

	// Create workflows that have never been analyzed
	testWorkflows := []*store.WorkflowRun{
		{
			WorkflowID:        "wf-never-1",
			RunID:             "run-1",
			ScriptName:        "pending-analysis",
			Status:            "COMPLETED",
			StartedAt:         oneHourAgo,
			CompletedAt:       &now,
			LastAnalyzedAt:    nil, // Never analyzed
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},
		{
			WorkflowID:        "wf-never-2",
			RunID:             "run-1",
			ScriptName:        "pending-analysis",
			Status:            "RUNNING",
			StartedAt:         oneHourAgo,
			CompletedAt:       nil,
			LastAnalyzedAt:    nil, // Never analyzed
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},
		{
			WorkflowID:        "wf-never-3",
			RunID:             "run-1",
			ScriptName:        "pending-analysis",
			Status:            "FAILED",
			StartedAt:         oneHourAgo,
			CompletedAt:       &now,
			LastAnalyzedAt:    nil, // Never analyzed
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},
	}

	// Insert test workflows
	for _, wf := range testWorkflows {
		err := insertTestWorkflowRun(ctx, indexerStore, wf)
		if err != nil {
			t.Fatalf("Failed to insert workflow %s: %v", wf.WorkflowID, err)
		}
	}

	t.Run("all_never_analyzed_workflows_returned", func(t *testing.T) {
		toIndex, err := indexerStore.GetRunsToIndex(ctx, 10, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index: %v", err)
		}

		if len(toIndex) != 3 {
			t.Errorf("Expected 3 never-analyzed workflows, got %d", len(toIndex))
		}

		// Verify all have nil LastAnalyzedAt
		for _, run := range toIndex {
			if run.LastAnalyzedAt != nil {
				t.Errorf("Expected nil LastAnalyzedAt, got %v", run.LastAnalyzedAt)
			}
		}
	})
}

func TestIndexerStoresRunningWorkflowCooldown(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, ctx context.Context) (indexer.IndexerStore, func(*indexer.IndexerRun) error)
	}{
		{
			name: "script store",
			setup: func(t *testing.T, ctx context.Context) (indexer.IndexerStore, func(*indexer.IndexerRun) error) {
				pool := dbtest.NewMaestroTestDB(t)
				mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
				if err != nil {
					t.Fatalf("Failed to create main store: %v", err)
				}
				indexerStore := NewScriptStore(mainStore, pool)
				return indexerStore, func(run *indexer.IndexerRun) error {
					return insertTestWorkflowRun(ctx, indexerStore, &store.WorkflowRun{
						WorkflowID:        run.WorkflowID,
						RunID:             run.RunID,
						ScriptName:        "test-script.star",
						Status:            run.Status,
						StartedAt:         run.StartedAt,
						LastAnalyzedAt:    run.LastAnalyzedAt,
						IndexedByVersion:  run.IndexedByVersion,
						ExecutionMetadata: []byte(`{}`),
					})
				}
			},
		},
		{
			name: "temporal store",
			setup: func(t *testing.T, ctx context.Context) (indexer.IndexerStore, func(*indexer.IndexerRun) error) {
				pool := dbtest.NewMaestroTestDB(t)
				mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
				if err != nil {
					t.Fatalf("Failed to create main store: %v", err)
				}
				indexerStore := temporalindexer.NewTemporalStore(mainStore, pool, "test-workflow-type")
				return indexerStore, func(run *indexer.IndexerRun) error {
					if err := mainStore.InsertTemporalWorkflowRun(ctx, run.WorkflowID, run.RunID, run.WorkflowType, run.StartedAt, nil, nil); err != nil {
						return err
					}
					return indexerStore.UpdateRun(ctx, run.WorkflowID, run.RunID, &indexer.IndexerRunUpdate{
						Status:           run.Status,
						LastAnalyzedAt:   run.LastAnalyzedAt,
						IndexedByVersion: run.IndexedByVersion,
					})
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			indexerStore, insertRun := tc.setup(t, ctx)
			cutoff := time.Now().UTC().Truncate(time.Second)
			afterCutoff := cutoff.Add(time.Minute)
			beforeCutoff := cutoff.Add(-time.Second)
			startedAt := cutoff.Add(-2 * time.Hour)

			runs := []*indexer.IndexerRun{
				{
					WorkflowID:       "wf-running-never-analyzed",
					RunID:            "run-1",
					WorkflowType:     "test-workflow-type",
					Status:           "RUNNING",
					StartedAt:        startedAt,
					IndexedByVersion: indexer.IndexerVersion,
				},
				{
					WorkflowID:       "wf-running-after-cutoff",
					RunID:            "run-1",
					WorkflowType:     "test-workflow-type",
					Status:           "RUNNING",
					StartedAt:        startedAt,
					LastAnalyzedAt:   &afterCutoff,
					IndexedByVersion: indexer.IndexerVersion,
				},
				{
					WorkflowID:       "wf-running-before-cutoff",
					RunID:            "run-1",
					WorkflowType:     "test-workflow-type",
					Status:           "RUNNING",
					StartedAt:        startedAt,
					LastAnalyzedAt:   &beforeCutoff,
					IndexedByVersion: indexer.IndexerVersion,
				},
			}
			for _, run := range runs {
				if err := insertRun(run); err != nil {
					t.Fatalf("Failed to insert workflow %s: %v", run.WorkflowID, err)
				}
			}

			toIndex, err := indexerStore.GetRunsToIndex(ctx, 10, cutoff)
			if err != nil {
				t.Fatalf("Failed to get runs to index: %v", err)
			}
			selected := make(map[string]bool, len(toIndex))
			for _, run := range toIndex {
				selected[run.WorkflowID] = true
			}
			for _, want := range []struct {
				workflowID string
				selected   bool
			}{
				{workflowID: "wf-running-never-analyzed", selected: true},
				{workflowID: "wf-running-after-cutoff", selected: false},
				{workflowID: "wf-running-before-cutoff", selected: true},
			} {
				if selected[want.workflowID] != want.selected {
					t.Errorf("selected[%q] = %t, want %t", want.workflowID, selected[want.workflowID], want.selected)
				}
			}

			pending, err := indexerStore.CountPendingIndexing(ctx, cutoff)
			if err != nil {
				t.Fatalf("Failed to count pending indexing: %v", err)
			}
			if pending != int64(len(toIndex)) {
				t.Errorf("Pending indexing count = %d, selected runs = %d", pending, len(toIndex))
			}

			processedAt := cutoff.Add(time.Second)
			for _, workflowID := range []string{"wf-running-never-analyzed", "wf-running-before-cutoff"} {
				if updateErr := indexerStore.UpdateRun(ctx, workflowID, "run-1", &indexer.IndexerRunUpdate{
					Status:           "RUNNING",
					LastAnalyzedAt:   &processedAt,
					IndexedByVersion: indexer.IndexerVersion,
				}); updateErr != nil {
					t.Fatalf("Failed to mark %s analyzed: %v", workflowID, updateErr)
				}
			}

			toIndex, err = indexerStore.GetRunsToIndex(ctx, 10, cutoff)
			if err != nil {
				t.Fatalf("Failed to get runs with the same cutoff: %v", err)
			}
			pending, err = indexerStore.CountPendingIndexing(ctx, cutoff)
			if err != nil {
				t.Fatalf("Failed to count runs with the same cutoff: %v", err)
			}
			if len(toIndex) != 0 || pending != 0 {
				t.Errorf("Same cutoff selected %d runs with pending count %d, want 0", len(toIndex), pending)
			}

			laterCutoff := processedAt.Add(time.Second)
			toIndex, err = indexerStore.GetRunsToIndex(ctx, 10, laterCutoff)
			if err != nil {
				t.Fatalf("Failed to get runs with a later cutoff: %v", err)
			}
			pending, err = indexerStore.CountPendingIndexing(ctx, laterCutoff)
			if err != nil {
				t.Fatalf("Failed to count runs with a later cutoff: %v", err)
			}
			if len(toIndex) != 2 || pending != int64(len(toIndex)) {
				t.Errorf("Later cutoff selected %d runs with pending count %d, want 2", len(toIndex), pending)
			}
		})
	}
}

// TestGetRunsToIndexTerminalWorkflows tests scenarios for completed workflows
func TestGetRunsToIndexTerminalWorkflows(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	now := time.Now()
	oneHourAgo := now.Add(-time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)
	threeHoursAgo := now.Add(-3 * time.Hour)

	testWorkflows := []*store.WorkflowRun{
		// Should be returned - completed after last analysis
		{
			WorkflowID:        "wf-completed-needs-final",
			RunID:             "run-1",
			ScriptName:        "test-script.star",
			Status:            "COMPLETED",
			StartedAt:         threeHoursAgo,
			CompletedAt:       &oneHourAgo,
			LastAnalyzedAt:    &twoHoursAgo, // Analyzed before completion
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},

		// Should NOT be returned - analyzed after completion
		{
			WorkflowID:        "wf-completed-analyzed-after",
			RunID:             "run-1",
			ScriptName:        "test-script.star",
			Status:            "COMPLETED",
			StartedAt:         threeHoursAgo,
			CompletedAt:       &twoHoursAgo,
			LastAnalyzedAt:    &oneHourAgo, // Analyzed after completion
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},

		// Should be returned - terminal but never analyzed
		{
			WorkflowID:        "wf-failed-never-analyzed",
			RunID:             "run-1",
			ScriptName:        "pending-analysis",
			Status:            "FAILED",
			StartedAt:         twoHoursAgo,
			CompletedAt:       &oneHourAgo,
			LastAnalyzedAt:    nil,
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},

		// Edge case: completed workflow without completion timestamp
		{
			WorkflowID:        "wf-completed-no-timestamp",
			RunID:             "run-1",
			ScriptName:        "pending-analysis",
			Status:            "COMPLETED",
			StartedAt:         oneHourAgo,
			CompletedAt:       nil, // Missing completion timestamp
			LastAnalyzedAt:    nil,
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		},
	}

	// Insert test workflows
	for _, wf := range testWorkflows {
		err := insertTestWorkflowRun(ctx, indexerStore, wf)
		if err != nil {
			t.Fatalf("Failed to insert workflow %s: %v", wf.WorkflowID, err)
		}
	}

	t.Run("terminal_workflows_needing_analysis", func(t *testing.T) {
		toIndex, err := indexerStore.GetRunsToIndex(ctx, 10, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index: %v", err)
		}

		expectedWorkflows := map[string]bool{
			"wf-completed-needs-final":  true, // Completed after last analysis
			"wf-failed-never-analyzed":  true, // Never analyzed
			"wf-completed-no-timestamp": true, // No completion timestamp, never analyzed
		}

		unexpectedWorkflows := map[string]bool{
			"wf-completed-analyzed-after": false, // Already analyzed after completion
		}

		returnedWorkflows := make(map[string]bool)
		for _, run := range toIndex {
			returnedWorkflows[run.WorkflowID] = true
		}

		for wfID := range expectedWorkflows {
			if !returnedWorkflows[wfID] {
				t.Errorf("Expected workflow %s to be returned but it wasn't", wfID)
			}
		}

		for wfID := range unexpectedWorkflows {
			if returnedWorkflows[wfID] {
				t.Errorf("Did not expect workflow %s to be returned but it was", wfID)
			}
		}
	})
}

// TestGetRunsToIndexEdgeCases tests boundary conditions and edge cases
func TestGetRunsToIndexEdgeCases(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	now := time.Now()

	t.Run("empty_database", func(t *testing.T) {
		var toIndex []*indexer.IndexerRun
		toIndex, err = indexerStore.GetRunsToIndex(ctx, 10, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index from empty DB: %v", err)
		}

		if len(toIndex) != 0 {
			t.Errorf("Expected 0 results from empty database, got %d", len(toIndex))
		}
	})

	t.Run("zero_limit", func(t *testing.T) {
		// Insert a test workflow first
		testWf := &store.WorkflowRun{
			WorkflowID:        "wf-test",
			RunID:             "run-1",
			ScriptName:        "pending-analysis",
			Status:            "RUNNING",
			StartedAt:         now,
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		}
		err = insertTestWorkflowRun(ctx, indexerStore, testWf)
		if err != nil {
			t.Fatalf("Failed to insert test workflow: %v", err)
		}

		toIndex, err := indexerStore.GetRunsToIndex(ctx, 0, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index with zero limit: %v", err)
		}

		if len(toIndex) != 0 {
			t.Errorf("Expected 0 results with zero limit, got %d", len(toIndex))
		}
	})

	t.Run("workflows_with_indexing_errors_excluded", func(t *testing.T) {
		// Create workflow with indexing error that has exceeded max retries
		errorMsg := "repeated indexing failure"
		errorWf := &store.WorkflowRun{
			WorkflowID:        "wf-error",
			RunID:             "run-1",
			ScriptName:        "test-script.star",
			Status:            "COMPLETED", // Keep temporal workflow status separate
			StartedAt:         now,
			CompletedAt:       &now,
			LastAnalyzedAt:    nil,
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
			IndexingError:     &errorMsg,
			IndexingRetries:   3, // Exceeded max retries (3 is the limit)
		}
		err := insertTestWorkflowRun(ctx, indexerStore, errorWf)
		if err != nil {
			t.Fatalf("Failed to insert error workflow: %v", err)
		}

		toIndex, err := indexerStore.GetRunsToIndex(ctx, 10, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index: %v", err)
		}

		// Should not include the error workflow
		for _, run := range toIndex {
			if run.WorkflowID == "wf-error" {
				t.Error("Workflow with INDEXING_ERROR status should be excluded")
			}
		}
	})
}

// TestGetMaxSequenceID tests the sequence ID tracking functionality
func TestGetMaxSequenceID(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Create a test workflow
	testWf := &store.WorkflowRun{
		WorkflowID:        "wf-sequence-test",
		RunID:             "run-1",
		ScriptName:        "test-script.star",
		Status:            "RUNNING",
		StartedAt:         time.Now(),
		IndexedByVersion:  indexer.IndexerVersion,
		ExecutionMetadata: []byte(`{}`),
	}
	err = insertTestWorkflowRun(ctx, indexerStore, testWf)
	if err != nil {
		t.Fatalf("Failed to insert test workflow: %v", err)
	}

	t.Run("no_events_returns_zero", func(t *testing.T) {
		maxSeq, err := indexerStore.GetMaxSequenceID(ctx, testWf.ID)
		if err != nil {
			t.Fatalf("Failed to get max sequence ID: %v", err)
		}

		if maxSeq != 0 {
			t.Errorf("Expected 0 for workflow with no events, got %d", maxSeq)
		}
	})

	t.Run("with_events_returns_max", func(t *testing.T) {
		// Insert test events with various sequence IDs
		events := []scriptworkflow.Event{
			scriptworkflow.NewFunctionCallEvent("test_function", []any{"arg1"}, map[string]any{}, "test.star:10"),
			scriptworkflow.NewFunctionReturnEvent("test_function", []any{"result"}),
			scriptworkflow.NewActivityStartEvent("TestActivity", []any{}),
		}
		// Set sequence IDs manually for test
		events[0].SetSequenceID(5)
		events[1].SetSequenceID(10)
		events[2].SetSequenceID(3)

		err := indexerStore.BulkInsertNewEvents(ctx, testWf.ID, analysisLogForEvents(t, events))
		if err != nil {
			t.Fatalf("Failed to insert test events: %v", err)
		}

		maxSeq, err := indexerStore.GetMaxSequenceID(ctx, testWf.ID)
		if err != nil {
			t.Fatalf("Failed to get max sequence ID: %v", err)
		}

		if maxSeq != 10 {
			t.Errorf("Expected max sequence ID 10, got %d", maxSeq)
		}
	})

	t.Run("nonexistent_workflow_returns_zero", func(t *testing.T) {
		maxSeq, err := indexerStore.GetMaxSequenceID(ctx, 99999)
		if err != nil {
			t.Fatalf("Failed to get max sequence ID for nonexistent workflow: %v", err)
		}

		if maxSeq != 0 {
			t.Errorf("Expected 0 for nonexistent workflow, got %d", maxSeq)
		}
	})
}

// TestBulkInsertNewEvents tests incremental event insertion
func TestEventInsertBatchBounds(t *testing.T) {
	if shouldFlushEventInsertBatch(0, 0, bulkEventInsertBatchBytes+1) {
		t.Fatal("empty batch must accept one oversized row so the row can fail or commit atomically")
	}
	if shouldFlushEventInsertBatch(1, bulkEventInsertBatchBytes-10, 11) != true {
		t.Fatal("batch should flush before crossing the byte limit")
	}
	if shouldFlushEventInsertBatch(1, bulkEventInsertBatchBytes-10, 10) {
		t.Fatal("batch should accept a row that reaches the byte limit exactly")
	}
	if !eventInsertBatchAtLimit(bulkEventInsertBatchSize, 1) {
		t.Fatal("batch should flush at the row limit")
	}
	if !eventInsertBatchAtLimit(1, bulkEventInsertBatchBytes) {
		t.Fatal("batch should flush at the byte limit")
	}
}

func TestBulkInsertNewEvents(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, closeStore, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	t.Cleanup(closeStore)
	indexerStore := NewScriptStore(mainStore, pool)

	t.Run("jsonb", func(t *testing.T) {
		testBulkInsertNewEventsJSONB(t, indexerStore)
	})

	// Create a test workflow
	testWf := &store.WorkflowRun{
		WorkflowID:        "wf-incremental-test",
		RunID:             "run-1",
		ScriptName:        "test-script.star",
		Status:            "RUNNING",
		StartedAt:         time.Now(),
		IndexedByVersion:  indexer.IndexerVersion,
		ExecutionMetadata: []byte(`{}`),
	}
	err = insertTestWorkflowRun(ctx, indexerStore, testWf)
	if err != nil {
		t.Fatalf("Failed to insert test workflow: %v", err)
	}

	t.Run("first_insertion_all_events", func(t *testing.T) {
		// Insert initial events
		initialEvents := []scriptworkflow.Event{
			scriptworkflow.NewFunctionCallEvent("workflow_start", []any{}, map[string]any{}, ""),
			scriptworkflow.NewFunctionCallEvent("test_function", []any{"arg1"}, map[string]any{}, "test.star:10"),
			scriptworkflow.NewFunctionReturnEvent("test_function", []any{"result"}),
		}
		// Set sequence IDs for testing
		initialEvents[0].SetSequenceID(1)
		initialEvents[1].SetSequenceID(2)
		initialEvents[2].SetSequenceID(3)

		err := indexerStore.BulkInsertNewEvents(ctx, testWf.ID, analysisLogForEvents(t, initialEvents))
		if err != nil {
			t.Fatalf("Failed to insert initial events: %v", err)
		}

		// Verify all events were inserted
		maxSeq, err := indexerStore.GetMaxSequenceID(ctx, testWf.ID)
		if err != nil {
			t.Fatalf("Failed to get max sequence ID: %v", err)
		}

		if maxSeq != 3 {
			t.Errorf("Expected max sequence ID 3, got %d", maxSeq)
		}
	})

	t.Run("incremental_insertion_only_new", func(t *testing.T) {
		// Try to insert mix of old and new events
		mixedEvents := []scriptworkflow.Event{
			scriptworkflow.NewFunctionCallEvent("duplicate_func", []any{}, map[string]any{}, ""),    // Should be skipped
			scriptworkflow.NewFunctionReturnEvent("duplicate_func", []any{"dup"}),                   // Should be skipped
			scriptworkflow.NewActivityStartEvent("NewActivity1", []any{}),                           // Should be inserted
			scriptworkflow.NewActivityCompleteEvent("NewActivity1", map[string]any{"status": "ok"}), // Should be inserted
		}
		// Set sequence IDs - 2 and 3 already exist, 4 and 5 are new
		mixedEvents[0].SetSequenceID(2)
		mixedEvents[1].SetSequenceID(3)
		mixedEvents[2].SetSequenceID(4)
		mixedEvents[3].SetSequenceID(5)

		err := indexerStore.BulkInsertNewEvents(ctx, testWf.ID, analysisLogForEvents(t, mixedEvents))
		if err != nil {
			t.Fatalf("Failed to insert mixed events: %v", err)
		}

		// Verify only new events were inserted
		maxSeq, err := indexerStore.GetMaxSequenceID(ctx, testWf.ID)
		if err != nil {
			t.Fatalf("Failed to get max sequence ID: %v", err)
		}

		if maxSeq != 5 {
			t.Errorf("Expected max sequence ID 5, got %d", maxSeq)
		}

		// Count total events - should be 5 (3 original + 2 new)
		var eventCount int
		countQuery := "SELECT COUNT(*) FROM script_workflow_events WHERE workflow_run_id = $1"
		err = pool.QueryRow(ctx, countQuery, testWf.ID).Scan(&eventCount)
		if err != nil {
			t.Fatalf("Failed to count events: %v", err)
		}

		if eventCount != 5 {
			t.Errorf("Expected 5 total events, got %d", eventCount)
		}
	})

	t.Run("all_old_events_no_insertion", func(t *testing.T) {
		// Try to insert only old events
		oldEvents := []scriptworkflow.Event{
			scriptworkflow.NewFunctionCallEvent("old_duplicate", []any{}, map[string]any{}, ""),
			scriptworkflow.NewFunctionReturnEvent("old_duplicate", []any{"old"}),
		}
		// Set sequence IDs to existing ones
		oldEvents[0].SetSequenceID(1)
		oldEvents[1].SetSequenceID(4)

		err := indexerStore.BulkInsertNewEvents(ctx, testWf.ID, analysisLogForEvents(t, oldEvents))
		if err != nil {
			t.Fatalf("Failed to handle old events: %v", err)
		}

		// Count should remain the same
		var eventCount int
		countQuery := "SELECT COUNT(*) FROM script_workflow_events WHERE workflow_run_id = $1"
		err = pool.QueryRow(ctx, countQuery, testWf.ID).Scan(&eventCount)
		if err != nil {
			t.Fatalf("Failed to count events: %v", err)
		}

		if eventCount != 5 {
			t.Errorf("Expected count to remain 5, got %d", eventCount)
		}
	})

	t.Run("insertion_crosses_copy_batch_boundary", func(t *testing.T) {
		const eventCount = bulkEventInsertBatchSize + 1
		events := make([]scriptworkflow.Event, 0, eventCount)
		for i := range eventCount {
			event := scriptworkflow.NewFunctionCallEvent("batched_function", []any{i}, map[string]any{}, "test.star:20")
			event.SetSequenceID(6 + i)
			events = append(events, event)
		}

		if err := indexerStore.BulkInsertNewEvents(ctx, testWf.ID, analysisLogForEvents(t, events)); err != nil {
			t.Fatalf("Failed to insert batched events: %v", err)
		}

		maxSeq, err := indexerStore.GetMaxSequenceID(ctx, testWf.ID)
		if err != nil {
			t.Fatalf("Failed to get max sequence ID: %v", err)
		}
		if want := 5 + eventCount; maxSeq != want {
			t.Errorf("Expected max sequence ID %d, got %d", want, maxSeq)
		}

		var storedCount int
		countQuery := "SELECT COUNT(*) FROM script_workflow_events WHERE workflow_run_id = $1"
		if err := pool.QueryRow(ctx, countQuery, testWf.ID).Scan(&storedCount); err != nil {
			t.Fatalf("Failed to count batched events: %v", err)
		}
		if want := 5 + eventCount; storedCount != want {
			t.Errorf("Expected %d total events, got %d", want, storedCount)
		}
	})

	t.Run("later_batch_failure_rolls_back_all_batches", func(t *testing.T) {
		workflowRun := &store.WorkflowRun{
			WorkflowID:        "wf-batch-rollback-test",
			RunID:             "run-1",
			ScriptName:        "test-script.star",
			Status:            "RUNNING",
			StartedAt:         time.Now(),
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: []byte(`{}`),
		}
		if err := insertTestWorkflowRun(ctx, indexerStore, workflowRun); err != nil {
			t.Fatalf("Failed to insert rollback workflow: %v", err)
		}

		events := make([]scriptworkflow.Event, 0, bulkEventInsertBatchSize+1)
		for i := range bulkEventInsertBatchSize {
			event := scriptworkflow.NewFunctionCallEvent("batched_function", []any{i}, nil, "test.star:20")
			event.SetSequenceID(i + 1)
			events = append(events, event)
		}
		duplicate := scriptworkflow.NewFunctionCallEvent("duplicate_sequence", nil, nil, "test.star:21")
		duplicate.SetSequenceID(1)
		events = append(events, duplicate)

		if err := indexerStore.BulkInsertNewEvents(ctx, workflowRun.ID, analysisLogForEvents(t, events)); err == nil {
			t.Fatal("Expected duplicate sequence in the later batch to fail")
		}

		var storedCount int
		if err := pool.QueryRow(ctx,
			"SELECT COUNT(*) FROM script_workflow_events WHERE workflow_run_id = $1",
			workflowRun.ID,
		).Scan(&storedCount); err != nil {
			t.Fatalf("Failed to count rolled-back events: %v", err)
		}
		if storedCount != 0 {
			t.Fatalf("Stored %d events after rollback, want 0", storedCount)
		}
	})
}

type retryTestClient struct {
	client.Client
	describeErr error
}

func (c *retryTestClient) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservicepb.DescribeWorkflowExecutionResponse, error) {
	status := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	switch workflowID {
	case "continued":
		status = enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW
	case "expired":
		return nil, errors.New("service unavailable")
	case "retry":
		if c.describeErr != nil {
			return nil, c.describeErr
		}
		status = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	}
	return &workflowservicepb.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: status, HistoryLength: 7},
	}, nil
}

func TestIndexerStoresRetryLimit(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, closeStore, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeStore)
	scripts := NewScriptStore(mainStore, pool)
	temporal := temporalindexer.NewTemporalStore(mainStore, pool, "test")
	for _, id := range []string{"retry", "escaped", "expired"} {
		if _, err := mainStore.InsertWorkflowRun(ctx, id, "run", "test.star", []byte(`{}`), time.Now(), nil, false); err != nil {
			t.Fatal(err)
		}
		if err := mainStore.InsertTemporalWorkflowRun(ctx, id, "run", "test", time.Now(), nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	for name, runs := range map[string]indexer.IndexerStore{"script": scripts, "temporal": temporal} {
		t.Run(name, func(t *testing.T) {
			closed := time.Now().Truncate(time.Microsecond)
			if err := runs.UpdateRun(ctx, "expired", "run", &indexer.IndexerRunUpdate{
				Status: "EXPIRED", CompletedAt: &closed, LastAnalyzedAt: &closed,
				IndexingError: stringPtr("workflow not found"), IndexingRetries: indexer.MaxRetryAttempts,
			}); err != nil {
				t.Fatal(err)
			}
			// A successful automatic pass must clear a previous error.
			if err := runs.UpdateRun(ctx, "escaped", "run", &indexer.IndexerRunUpdate{
				Status: "RUNNING", IndexingError: stringPtr("previous error"), IndexingRetries: 2,
			}); err != nil {
				t.Fatal(err)
			}
			tc := &retryTestClient{}
			indexFn := func(context.Context, *indexer.IndexerRun) error { return nil }
			batchSizes := []int{2, 1, 1, 0}
			recovered := false
			if runs == scripts {
				// Describe reports CONTINUED_AS_NEW just before the third COPY failure.
				if err := insertTestWorkflowRun(ctx, scripts, &store.WorkflowRun{
					WorkflowID: "continued", RunID: "run", ScriptName: "test.star", ExecutionMetadata: []byte(`{}`),
					Status: "RUNNING", StartedAt: time.Now(), IndexingRetries: indexer.MaxRetryAttempts - 1,
					IndexingError: stringPtr("previous error"),
				}); err != nil {
					t.Fatal(err)
				}
				batchSizes[0]++
				event := scriptworkflow.NewFunctionReturnEvent("test", []any{`\u0000`})
				event.SetSequenceID(1)
				valid := analysisLogForEvents(t, []scriptworkflow.Event{event})
				// A duplicate sequence forces a real COPY failure.
				invalid := analysisLogForEvents(t, []scriptworkflow.Event{event, event})
				indexFn = func(ctx context.Context, run *indexer.IndexerRun) error {
					if !recovered && (run.WorkflowID == "retry" || run.WorkflowID == "continued") {
						return scripts.BulkInsertNewEvents(ctx, run.ID, invalid)
					}
					return scripts.BulkInsertNewEvents(ctx, run.ID, valid)
				}
			} else {
				tc.describeErr = errors.New("service unavailable")
			}
			idx := indexer.NewIndexer(runs, tc, nil, "test", indexFn, indexer.DefaultIndexerConfig())
			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestActivityEnvironment()
			env.RegisterActivity(idx.IndexBatchActivity)
			env.RegisterActivity(idx.BulkReindexActivity)
			checkRun := func(id, status string, retries int) *indexer.IndexerRun {
				t.Helper()
				got, err := runs.GetIndexerRun(ctx, id, "run")
				if err != nil {
					t.Fatal(err)
				}
				wantError := retries > 0
				if got.Status != status || got.IndexingRetries != retries || (got.IndexingError != nil) != wantError || got.LastAnalyzedAt == nil {
					t.Fatalf("%s: got %+v, want %s with %d retries", id, got, status, retries)
				}
				if runs == scripts && wantError && id != "expired" {
					msg := *got.IndexingError
					if !strings.Contains(msg, "failed to copy event batch") || !strings.Contains(msg, "SQLSTATE 23505") {
						t.Errorf("%s: expected duplicate sequence during COPY, got %q", id, msg)
					}
				}
				if runs == scripts {
					wantLength := int64(7)
					if retries > 0 {
						wantLength = 0
					}
					if got.HistoryLength != wantLength {
						t.Errorf("%s history length = %d, want %d", id, got.HistoryLength, wantLength)
					}
				}
				return got
			}

			// Each activity reloads candidates from the database after the cooldown.
			cutoff := time.Now().Add(time.Hour)
			for pass, want := range batchSizes {
				value, err := env.ExecuteActivity(idx.IndexBatchActivity, indexer.IndexBatchActivityArgs{RunningCooldownCutoff: &cutoff})
				if err != nil {
					t.Fatal(err)
				}
				var batch indexer.IndexBatchActivityResult
				if err := value.Get(&batch); err != nil {
					t.Fatal(err)
				}
				if batch.ProcessedCount != want {
					t.Fatalf("pass %d processed %d runs, want %d", pass+1, batch.ProcessedCount, want)
				}
				if pass == 0 {
					checkRun("escaped", "COMPLETED", 0)
					if runs == scripts {
						checkRun("continued", "CONTINUED_AS_NEW", indexer.MaxRetryAttempts)
					}
				}
				if pass+1 < indexer.MaxRetryAttempts {
					checkRun("retry", "RUNNING", pass+1)
				} else {
					checkRun("retry", "INDEXING_ERROR", indexer.MaxRetryAttempts)
				}
			}

			recovered = true
			tc.describeErr = nil
			value, err := env.ExecuteActivity(idx.BulkReindexActivity, indexer.BulkReindexArgs{
				Workflows: []indexer.WorkflowIdentifier{
					{WorkflowID: "expired", RunID: "run"},
					{WorkflowID: "retry", RunID: "run"},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			var result indexer.BulkReindexResult
			if err := value.Get(&result); err != nil || result.SuccessCount != 1 || result.FailedCount != 1 {
				t.Fatalf("manual reindex: %+v, err = %v", result, err)
			}
			checkRun("retry", "RUNNING", 0)
			expired := checkRun("expired", "EXPIRED", indexer.MaxRetryAttempts)
			if len(result.Errors) != 1 || result.Errors[0].WorkflowID != "expired" || result.Errors[0].Error != *expired.IndexingError {
				t.Errorf("manual reindex errors = %+v, want persisted error %q for expired run", result.Errors, *expired.IndexingError)
			}
			if expired.CompletedAt == nil || !expired.CompletedAt.Equal(closed) {
				t.Errorf("expired run completion changed from %v to %v", closed, expired.CompletedAt)
			}
			if runs == scripts {
				for _, id := range []string{"escaped", "retry"} {
					events, err := scripts.GetWorkflowEvents(ctx, id, "run")
					if err != nil {
						t.Fatal(err)
					}
					if len(events) != 1 || events[0].SequenceID != 1 {
						t.Errorf("%s: expected one committed event, got %v", id, events)
					}
				}
			}
		})
	}
}

func TestGetRunsToIndexContinuedAsNew(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	now := time.Now()
	oneHourAgo := now.Add(-time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)

	testCases := []struct {
		name             string
		status           string
		completedAt      *time.Time
		lastAnalyzedAt   *time.Time
		shouldBeReturned bool
	}{
		{
			name:             "continued_as_new_never_analyzed",
			status:           "CONTINUED_AS_NEW",
			completedAt:      &oneHourAgo,
			lastAnalyzedAt:   nil,
			shouldBeReturned: true,
		},
		{
			name:             "continued_as_new_needs_final_analysis",
			status:           "CONTINUED_AS_NEW",
			completedAt:      &oneHourAgo,
			lastAnalyzedAt:   &twoHoursAgo,
			shouldBeReturned: true,
		},
		{
			name:             "continued_as_new_already_analyzed",
			status:           "CONTINUED_AS_NEW",
			completedAt:      &twoHoursAgo,
			lastAnalyzedAt:   &oneHourAgo,
			shouldBeReturned: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			run := &store.WorkflowRun{
				WorkflowID:        "wf-" + tc.name,
				RunID:             "run-1",
				ScriptName:        "test-script.star",
				Status:            tc.status,
				StartedAt:         twoHoursAgo,
				CompletedAt:       tc.completedAt,
				LastAnalyzedAt:    tc.lastAnalyzedAt,
				IndexedByVersion:  indexer.IndexerVersion,
				ExecutionMetadata: []byte(`{}`),
			}

			err := insertTestWorkflowRun(ctx, indexerStore, run)
			if err != nil {
				t.Fatalf("Failed to insert test workflow: %v", err)
			}

			runsToIndex, err := indexerStore.GetRunsToIndex(ctx, 100, time.Now().Add(-time.Minute))
			if err != nil {
				t.Fatalf("Failed to get runs to index: %v", err)
			}

			found := false
			for _, indexedRun := range runsToIndex {
				if indexedRun.WorkflowID == run.WorkflowID {
					found = true
					break
				}
			}

			if found != tc.shouldBeReturned {
				t.Errorf("Test case %s: expected returned=%t, got returned=%t", tc.name, tc.shouldBeReturned, found)
			}
		})
	}
}
