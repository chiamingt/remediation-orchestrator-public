// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package indexer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservicepb "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestIsWorkflowNotFoundError(t *testing.T) {
	idx := &Indexer{}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"typed serviceerror NotFound", serviceerror.NewNotFound("workflow not found in namespace"), true},
		{"wrapped typed NotFound", fmt.Errorf("failed to describe: %w", serviceerror.NewNotFound("gone")), true},
		{"invalid runid", errors.New("invalid runid: abc123"), true},
		{"plain not-found string is not classified", errors.New("script not found in analysis log"), false},
		{"TMPRL1100 replay error is not NotFound", errors.New("failed to analyze workflow: [TMPRL1100] lookup failed for scheduledEventID to activityID: scheduleEventID: 105, activityID: 105"), false},
		{"connection timeout", errors.New("connection timeout"), false},
		{"context deadline exceeded", errors.New("context deadline exceeded"), false},
		{"empty error", errors.New(""), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := idx.IsWorkflowNotFoundError(c.err)
			if got != c.want {
				t.Errorf("IsWorkflowNotFoundError(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

func TestClassifyIndexingError(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{errors.New("replay failed"), "replay_error"},
		{errors.New("failed to analyze workflow"), "analysis_error"},
		{errors.New("database connection lost"), "database_error"},
		{errors.New("sql query failed"), "database_error"},
		{errors.New("connection timeout"), "timeout"},
		{errors.New("something unexpected"), "other"},
		{nil, "unknown"},
	}
	for _, c := range cases {
		got := classifyIndexingError(c.err)
		if got != c.want {
			t.Errorf("classifyIndexingError(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}

func TestIsTerminalStatus(t *testing.T) {
	testCases := []struct {
		status   string
		expected bool
	}{
		{"COMPLETED", true},
		{"FAILED", true},
		{"TERMINATED", true},
		{"CANCELED", true},
		{"TIMED_OUT", true},
		{"RUNNING", false},
		{"", false},
		{"PENDING", false},
		{"EXPIRED", false},
		{"CONTINUED_AS_NEW", false},
	}

	for _, tc := range testCases {
		t.Run(tc.status, func(t *testing.T) {
			result := IsTerminalStatus(tc.status)
			if result != tc.expected {
				t.Errorf("IsTerminalStatus(%q) = %v, want %v", tc.status, result, tc.expected)
			}
		})
	}
}

type fakeIndexerStore struct {
	runs                []*IndexerRun
	getRunsCutoffs      []time.Time
	countPendingCutoffs []time.Time
	updateCalls         []fakeUpdateCall
	successUpdateErr    error
}

type fakeUpdateCall struct {
	tenantUUID string
	workflowID string
	runID      string
	update     IndexerRunUpdate
}

type fakeTemporalClient struct {
	client.Client
	historyLength int64
	paused        bool
	describeErr   error
}

func (c *fakeTemporalClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservicepb.DescribeWorkflowExecutionResponse, error) {
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	status := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	if c.paused {
		status = enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED
	}
	return &workflowservicepb.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status:        status,
			HistoryLength: c.historyLength,
		},
	}, nil
}

func (s *fakeIndexerStore) GetRunsToIndex(_ context.Context, _ int, runningCooldownCutoff time.Time) ([]*IndexerRun, error) {
	s.getRunsCutoffs = append(s.getRunsCutoffs, runningCooldownCutoff)
	return s.runs, nil
}

func (s *fakeIndexerStore) CountPendingIndexing(_ context.Context, runningCooldownCutoff time.Time) (int64, error) {
	s.countPendingCutoffs = append(s.countPendingCutoffs, runningCooldownCutoff)
	return int64(len(s.runs)), nil
}

func (s *fakeIndexerStore) GetIndexerRun(_ context.Context, workflowID, runID string) (*IndexerRun, error) {
	for _, run := range s.runs {
		if run.WorkflowID == workflowID && run.RunID == runID {
			return run, nil
		}
	}
	return nil, errors.New("not found")
}

func (s *fakeIndexerStore) UpdateRun(ctx context.Context, workflowID, runID string, update *IndexerRunUpdate) error {
	s.updateCalls = append(s.updateCalls, fakeUpdateCall{
		tenantUUID: tenantcontext.FromActivityContext(ctx),
		workflowID: workflowID,
		runID:      runID,
		update:     *update,
	})
	if update.IndexingError == nil {
		return s.successUpdateErr
	}
	return nil
}

func executeIndexBatchActivity(t *testing.T, idx *Indexer, args IndexBatchActivityArgs) *IndexBatchActivityResult {
	t.Helper()

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestActivityEnvironment()
	env.RegisterActivity(idx.IndexBatchActivity)

	value, err := env.ExecuteActivity(idx.IndexBatchActivity, args)
	if err != nil {
		t.Fatalf("ExecuteActivity(IndexBatchActivity): %v", err)
	}

	var result IndexBatchActivityResult
	if err := value.Get(&result); err != nil {
		t.Fatalf("Decoding IndexBatchActivity result: %v", err)
	}
	return &result
}

func TestIndexBatchActivityUsesScheduledTimeAcrossRetries(t *testing.T) {
	store := &fakeIndexerStore{}
	config := DefaultIndexerConfig()
	config.PollInterval = 10 * time.Minute
	idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", nil, config)

	var scheduledTimes []time.Time
	var cutoffs []time.Time
	activityWithRetry := func(ctx context.Context, args IndexBatchActivityArgs) (*IndexBatchActivityResult, error) {
		result, err := idx.IndexBatchActivity(ctx, args)
		if err != nil {
			return nil, err
		}
		scheduledTimes = append(scheduledTimes, activity.GetInfo(ctx).ScheduledTime)
		cutoffs = append(cutoffs, *result.RunningCooldownCutoff)
		if len(scheduledTimes) == 1 {
			return nil, errors.New("retry after writeback")
		}
		return result, nil
	}

	idx.IndexBatchActivityFn = temporalutil.NewExecuteActivityFunc(
		"indexer-test", "index-batch-retry", activityWithRetry, temporalutil.DefaultFastTimeout,
	)
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(activityWithRetry, activity.RegisterOptions{Name: "indexer-test/index-batch-retry"})
	env.RegisterWorkflow(idx.IndexerWorkflow)
	env.ExecuteWorkflow(idx.IndexerWorkflow, IndexBatchArgs{MaxBatches: 1})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("IndexerWorkflow failed: %v", err)
	}
	if len(scheduledTimes) != 2 {
		t.Fatalf("activity attempts = %d, want 2", len(scheduledTimes))
	}
	if !scheduledTimes[0].Equal(scheduledTimes[1]) {
		t.Fatalf("ScheduledTime changed across retries: %v, %v", scheduledTimes[0], scheduledTimes[1])
	}
	wantCutoff := scheduledTimes[0].Add(-config.PollInterval)
	for attempt, cutoff := range cutoffs {
		if !cutoff.Equal(wantCutoff) {
			t.Errorf("attempt %d cutoff = %v, want %v", attempt+1, cutoff, wantCutoff)
		}
	}
	wantStoreCutoffs := []time.Time{wantCutoff, wantCutoff}
	if !slices.Equal(store.getRunsCutoffs, wantStoreCutoffs) {
		t.Errorf("GetRunsToIndex cutoffs = %v, want %v", store.getRunsCutoffs, wantStoreCutoffs)
	}
}

func TestIndexBatchActivityPreservesProvidedRunningCooldownCutoff(t *testing.T) {
	store := &fakeIndexerStore{}
	idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", nil, DefaultIndexerConfig())
	cutoff := time.Date(2026, time.July, 14, 12, 0, 0, 0, time.UTC)

	result := executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{RunningCooldownCutoff: &cutoff})

	if result.RunningCooldownCutoff == nil || !result.RunningCooldownCutoff.Equal(cutoff) {
		t.Fatalf("RunningCooldownCutoff = %v, want %v", result.RunningCooldownCutoff, cutoff)
	}
	if len(store.getRunsCutoffs) != 1 || !store.getRunsCutoffs[0].Equal(cutoff) {
		t.Errorf("GetRunsToIndex cutoffs = %v, want [%v]", store.getRunsCutoffs, cutoff)
	}
}

func TestIndexBatchActivityCountsPendingOnlyForFullBatch(t *testing.T) {
	cutoff := time.Date(2026, time.July, 14, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name             string
		batchSize        int
		skipPendingCount bool
		wantCountCutoffs []time.Time
	}{
		{name: "full batch", batchSize: 1, wantCountCutoffs: []time.Time{cutoff}},
		{name: "batch that is not full", batchSize: 2},
		{name: "full batch that skips the count", batchSize: 1, skipPendingCount: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
			store := &fakeIndexerStore{runs: []*IndexerRun{{
				TenantUUID:   &tenantUUID,
				WorkflowID:   "wf",
				RunID:        "run",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			}}}
			idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", func(context.Context, *IndexerRun) error {
				return nil
			}, DefaultIndexerConfig())

			executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{
				BatchSize:             tt.batchSize,
				RunningCooldownCutoff: &cutoff,
				SkipPendingCount:      tt.skipPendingCount,
			})

			if !slices.EqualFunc(store.countPendingCutoffs, tt.wantCountCutoffs, time.Time.Equal) {
				t.Errorf("CountPendingIndexing cutoffs = %v, want %v", store.countPendingCutoffs, tt.wantCountCutoffs)
			}
			if len(store.getRunsCutoffs) != 1 {
				t.Errorf("GetRunsToIndex calls = %d, want 1", len(store.getRunsCutoffs))
			}
		})
	}
}

func TestIndexerWorkflowReusesRunningCooldownCutoff(t *testing.T) {
	const batchSize = 7
	cutoff := time.Date(2026, time.July, 14, 12, 0, 0, 0, time.UTC)
	var received []IndexBatchActivityArgs
	indexBatch := func(_ context.Context, args IndexBatchActivityArgs) (*IndexBatchActivityResult, error) {
		received = append(received, args)
		processed := 0
		var resultCutoff *time.Time
		if len(received) == 1 {
			processed = 1
			resultCutoff = &cutoff
		} else if len(received) == 2 {
			processed = 1
		}
		return &IndexBatchActivityResult{
			ProcessedCount:        processed,
			RunningCooldownCutoff: resultCutoff,
		}, nil
	}

	idx := &Indexer{
		IndexBatchActivityFn: temporalutil.NewExecuteActivityFunc(
			"indexer-test", "index-batch", indexBatch, temporalutil.DefaultFastTimeout,
		),
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(indexBatch, activity.RegisterOptions{Name: "indexer-test/index-batch"})
	env.RegisterWorkflow(idx.IndexerWorkflow)
	env.ExecuteWorkflow(idx.IndexerWorkflow, IndexBatchArgs{BatchSize: batchSize, MaxBatches: 3})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("IndexerWorkflow failed: %v", err)
	}
	if len(received) != 3 {
		t.Fatalf("activity calls = %d, want 3", len(received))
	}
	if received[0].BatchSize != batchSize {
		t.Fatalf("first BatchSize = %d, want %d", received[0].BatchSize, batchSize)
	}
	if received[0].RunningCooldownCutoff != nil {
		t.Fatalf("first cutoff = %v, want nil", received[0].RunningCooldownCutoff)
	}
	if received[0].SkipPendingCount {
		t.Fatalf("first SkipPendingCount = true, want false")
	}
	for i := 1; i < len(received); i++ {
		if !received[i].SkipPendingCount {
			t.Fatalf("call %d SkipPendingCount = false, want true", i+1)
		}
		if received[i].RunningCooldownCutoff == nil || *received[i].RunningCooldownCutoff != cutoff {
			t.Fatalf("call %d cutoff = %v, want %v", i+1, received[i].RunningCooldownCutoff, cutoff)
		}
	}

	var result IndexBatchResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("GetWorkflowResult: %v", err)
	}
	if result.ProcessedCount != 2 {
		t.Errorf("ProcessedCount = %d, want 2", result.ProcessedCount)
	}
}

func TestIndexBatchActivity_UsesRunScopedTenantContextForSuccessAndAnalysis(t *testing.T) {
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	store := &fakeIndexerStore{
		runs: []*IndexerRun{
			{
				TenantUUID:   &tenantA,
				WorkflowID:   "wf-shared",
				RunID:        "run-shared",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
			{
				TenantUUID:   &tenantB,
				WorkflowID:   "wf-shared",
				RunID:        "run-shared",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
		},
	}

	var analysisTenantUUIDs []string
	idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", func(ctx context.Context, run *IndexerRun) error {
		analysisTenantUUIDs = append(analysisTenantUUIDs, tenantcontext.FromActivityContext(ctx))
		return nil
	}, DefaultIndexerConfig())

	result := executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{BatchSize: 10})
	if result.ProcessedCount != 2 {
		t.Fatalf("ProcessedCount = %d, want 2", result.ProcessedCount)
	}

	wantTenants := []string{tenantA.String(), tenantB.String()}
	if !slices.Equal(analysisTenantUUIDs, wantTenants) {
		t.Fatalf("analysis tenant UUIDs = %v, want %v", analysisTenantUUIDs, wantTenants)
	}
	if len(store.updateCalls) != 2 {
		t.Fatalf("UpdateRun calls = %d, want 2", len(store.updateCalls))
	}
	gotUpdateTenants := []string{store.updateCalls[0].tenantUUID, store.updateCalls[1].tenantUUID}
	if !slices.Equal(gotUpdateTenants, wantTenants) {
		t.Fatalf("update tenant UUIDs = %v, want %v", gotUpdateTenants, wantTenants)
	}
}

func TestIndexBatchActivity_UsesRunScopedTenantContextForErrorWriteback(t *testing.T) {
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	store := &fakeIndexerStore{
		runs: []*IndexerRun{
			{
				TenantUUID:   &tenantA,
				WorkflowID:   "wf-shared",
				RunID:        "run-shared",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
			{
				TenantUUID:   &tenantB,
				WorkflowID:   "wf-shared",
				RunID:        "run-shared",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
		},
	}

	idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", func(ctx context.Context, run *IndexerRun) error {
		return errors.New("failed to analyze workflow for " + tenantcontext.FromActivityContext(ctx))
	}, DefaultIndexerConfig())

	result := executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{BatchSize: 10})
	if result.ProcessedCount != 2 {
		t.Fatalf("ProcessedCount = %d, want 2", result.ProcessedCount)
	}
	if len(store.updateCalls) != 2 {
		t.Fatalf("UpdateRun calls = %d, want 2", len(store.updateCalls))
	}

	wantTenants := []string{tenantA.String(), tenantB.String()}
	gotUpdateTenants := []string{store.updateCalls[0].tenantUUID, store.updateCalls[1].tenantUUID}
	if !slices.Equal(gotUpdateTenants, wantTenants) {
		t.Fatalf("error update tenant UUIDs = %v, want %v", gotUpdateTenants, wantTenants)
	}
}

func TestIndexBatchActivityRetryWriteback(t *testing.T) {
	closed := time.Now().Add(-time.Hour)
	missing := serviceerror.NewNotFound("workflow not found")
	unavailable := errors.New("service unavailable")
	previous := "previous error"
	for _, tc := range []struct {
		name, status, wantStatus string
		closedAt                 *time.Time
		describeErr, updateErr   error
	}{
		{"write failed", "RUNNING", "INDEXING_ERROR", nil, nil, unavailable},
		{"completed", "COMPLETED", "COMPLETED", &closed, unavailable, nil},
		{"continued and missing", "CONTINUED_AS_NEW", "EXPIRED", nil, missing, nil},
		{"completed and missing", "COMPLETED", "COMPLETED", &closed, missing, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &IndexerRun{
				Status: tc.status, CompletedAt: tc.closedAt, HistoryLength: 5,
				IndexingError: &previous, IndexingRetries: MaxRetryAttempts - 1,
			}
			store := &fakeIndexerStore{runs: []*IndexerRun{run}, successUpdateErr: tc.updateErr}
			temporalClient := &fakeTemporalClient{historyLength: 7, describeErr: tc.describeErr}
			idx := NewIndexer(store, temporalClient, nil, "test", func(context.Context, *IndexerRun) error {
				return nil
			}, DefaultIndexerConfig())
			executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{})
			calls := store.updateCalls
			if tc.updateErr != nil {
				if len(calls) != 2 {
					t.Fatalf("got %d updates, want a failed reset followed by an error writeback", len(calls))
				}
				reset := calls[0].update
				if reset.IndexingError != nil || reset.IndexingRetries != 0 || reset.HistoryLength != temporalClient.historyLength {
					t.Errorf("first update = %+v, want cleared error and retries with current history", reset)
				}
			} else if len(calls) != 1 {
				t.Fatalf("got %d updates, want one error writeback", len(calls))
			}
			got := calls[len(calls)-1].update
			if got.IndexingRetries != MaxRetryAttempts || got.IndexingError == nil || got.Status != tc.wantStatus || got.HistoryLength != 0 {
				t.Errorf("error writeback = %+v, want %s at retry limit with cleared history", got, tc.wantStatus)
			}
			if tc.closedAt != nil && (got.CompletedAt == nil || !got.CompletedAt.Equal(*tc.closedAt)) {
				t.Errorf("completion time changed from %v to %v", tc.closedAt, got.CompletedAt)
			}
			if tc.wantStatus == "EXPIRED" && got.CompletedAt == nil {
				t.Error("expired run missing completion time")
			}
		})
	}
}

// TestIndexBatchActivity_TMPRL1100DoesNotShortCircuitToExpired guards against
// the classifier regressing to treat TMPRL1100 as "not found". TMPRL1100 is a
// replay-determinism error — the workflow history exists in Temporal, the
// replayer just can't correlate it to current code. It should flow through
// the normal retry path (retries++, status stays RUNNING this pass), not the
// isNotFound short-circuit that would prematurely flip status to EXPIRED.
func TestIndexBatchActivity_TMPRL1100DoesNotShortCircuitToExpired(t *testing.T) {
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	store := &fakeIndexerStore{
		runs: []*IndexerRun{
			{
				TenantUUID:   &tenantA,
				WorkflowID:   "wf-replay-fail",
				RunID:        "run-replay-fail",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
		},
	}

	tmpRL1100 := errors.New("failed to analyze workflow: [TMPRL1100] lookup failed for scheduledEventID to activityID: scheduleEventID: 105, activityID: 105")
	idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", func(ctx context.Context, run *IndexerRun) error {
		return tmpRL1100
	}, DefaultIndexerConfig())

	result := executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{BatchSize: 10})
	if result.ProcessedCount != 1 {
		t.Fatalf("ProcessedCount = %d, want 1", result.ProcessedCount)
	}
	if len(store.updateCalls) != 1 {
		t.Fatalf("UpdateRun calls = %d, want 1", len(store.updateCalls))
	}
	update := store.updateCalls[0].update
	if update.Status == "EXPIRED" {
		t.Errorf("Status = EXPIRED; TMPRL1100 should NOT short-circuit to EXPIRED — it is a replay error, not a not-found")
	}
	if update.Status != "RUNNING" {
		t.Errorf("Status = %q, want RUNNING (retries < max should leave status unchanged)", update.Status)
	}
	if update.IndexingRetries != 1 {
		t.Errorf("IndexingRetries = %d, want 1 (one failed pass bumps from 0 to 1)", update.IndexingRetries)
	}
	if update.IndexingError == nil || !strings.Contains(*update.IndexingError, "TMPRL1100") {
		t.Errorf("IndexingError lost the original message: %v", update.IndexingError)
	}
}

func TestIndexBatchActivity_PerRunTimeoutMarksErrorAndContinues(t *testing.T) {
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	store := &fakeIndexerStore{
		runs: []*IndexerRun{
			{
				TenantUUID:   &tenantA,
				WorkflowID:   "wf-timeout",
				RunID:        "run-timeout",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
			{
				TenantUUID:   &tenantA,
				WorkflowID:   "wf-next",
				RunID:        "run-next",
				WorkflowType: "script-workflow",
				Status:       "RUNNING",
				StartedAt:    time.Now().Add(-time.Hour),
			},
		},
	}

	cfg := DefaultIndexerConfig()
	cfg.RunTimeout = time.Nanosecond
	idx := NewIndexer(store, &fakeTemporalClient{}, nil, "script-workflow", func(ctx context.Context, run *IndexerRun) error {
		if run.WorkflowID == "wf-timeout" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}, cfg)

	result := executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{BatchSize: 10})
	if result.ProcessedCount != 2 {
		t.Fatalf("ProcessedCount = %d, want 2", result.ProcessedCount)
	}
	if len(store.updateCalls) != 2 {
		t.Fatalf("UpdateRun calls = %d, want 2", len(store.updateCalls))
	}

	timeoutUpdate := store.updateCalls[0].update
	if timeoutUpdate.Status != "RUNNING" {
		t.Errorf("timeout status = %q, want RUNNING", timeoutUpdate.Status)
	}
	if timeoutUpdate.IndexingRetries != 1 {
		t.Errorf("timeout retries = %d, want 1", timeoutUpdate.IndexingRetries)
	}
	if timeoutUpdate.IndexingError == nil || !strings.Contains(*timeoutUpdate.IndexingError, "per-run timeout") {
		t.Errorf("timeout error = %v, want per-run timeout context", timeoutUpdate.IndexingError)
	}

	nextUpdate := store.updateCalls[1].update
	if nextUpdate.IndexingError != nil {
		t.Errorf("next run IndexingError = %v, want nil", nextUpdate.IndexingError)
	}
	if nextUpdate.IndexingRetries != 0 {
		t.Errorf("next run retries = %d, want 0", nextUpdate.IndexingRetries)
	}
}

func TestIndexBatchActivityReplaysOnlyChangedHistory(t *testing.T) {
	replayErr := errors.New("failed to analyze workflow")
	tests := []struct {
		name              string
		storedLength      int64
		storedVersion     int
		describeLength    int64
		neverAnalyzed     bool
		paused            bool
		replayErr         error
		wantReplays       int
		wantHistoryLength int64
	}{
		{name: "same length", storedLength: 7, storedVersion: IndexerVersion, describeLength: 7, wantReplays: 0, wantHistoryLength: 7},
		{name: "same length while paused", storedLength: 7, storedVersion: IndexerVersion, describeLength: 7, paused: true, wantReplays: 0, wantHistoryLength: 7},
		{name: "longer history", storedLength: 7, storedVersion: IndexerVersion, describeLength: 9, wantReplays: 1, wantHistoryLength: 9},
		{name: "no replay recorded", storedLength: 0, storedVersion: IndexerVersion, describeLength: 9, wantReplays: 1, wantHistoryLength: 9},
		{name: "older indexer version", storedLength: 7, storedVersion: IndexerVersion - 1, describeLength: 7, wantReplays: 1, wantHistoryLength: 7},
		{name: "never analyzed", storedLength: 7, storedVersion: IndexerVersion, describeLength: 7, neverAnalyzed: true, wantReplays: 1, wantHistoryLength: 7},
		{name: "failed replay", storedLength: 7, storedVersion: IndexerVersion, describeLength: 9, replayErr: replayErr, wantReplays: 1, wantHistoryLength: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lastAnalyzedAt := time.Now().Add(-time.Hour)
			store := &fakeIndexerStore{runs: []*IndexerRun{{
				WorkflowID:       "wf",
				RunID:            "run",
				WorkflowType:     "script-workflow",
				Status:           "RUNNING",
				StartedAt:        time.Now().Add(-2 * time.Hour),
				LastAnalyzedAt:   &lastAnalyzedAt,
				IndexedByVersion: tt.storedVersion,
				HistoryLength:    tt.storedLength,
			}}}
			if tt.neverAnalyzed {
				store.runs[0].LastAnalyzedAt = nil
			}
			replays := 0
			temporalClient := &fakeTemporalClient{historyLength: tt.describeLength, paused: tt.paused}
			idx := NewIndexer(store, temporalClient, nil, "script-workflow", func(context.Context, *IndexerRun) error {
				replays++
				return tt.replayErr
			}, DefaultIndexerConfig())

			executeIndexBatchActivity(t, idx, IndexBatchActivityArgs{BatchSize: 10})

			if replays != tt.wantReplays {
				t.Errorf("replays = %d, want %d", replays, tt.wantReplays)
			}
			if len(store.updateCalls) != 1 {
				t.Fatalf("UpdateRun calls = %d, want 1", len(store.updateCalls))
			}
			update := store.updateCalls[0].update
			if update.HistoryLength != tt.wantHistoryLength {
				t.Errorf("HistoryLength = %d, want %d", update.HistoryLength, tt.wantHistoryLength)
			}
			if update.LastAnalyzedAt == nil || !update.LastAnalyzedAt.After(lastAnalyzedAt) {
				t.Errorf("LastAnalyzedAt = %v, want after %v", update.LastAnalyzedAt, lastAnalyzedAt)
			}
			if tt.wantReplays == 0 && update.Status != "RUNNING" {
				t.Errorf("Status = %q, want RUNNING", update.Status)
			}
		})
	}
}

func TestBulkReindexActivityReplaysUnchangedHistory(t *testing.T) {
	store := &fakeIndexerStore{runs: []*IndexerRun{{
		WorkflowID:       "wf",
		RunID:            "run",
		WorkflowType:     "script-workflow",
		Status:           "RUNNING",
		StartedAt:        time.Now().Add(-time.Hour),
		IndexedByVersion: IndexerVersion,
		HistoryLength:    7,
	}}}
	replays := 0
	idx := NewIndexer(store, &fakeTemporalClient{historyLength: 7}, nil, "script-workflow", func(context.Context, *IndexerRun) error {
		replays++
		return nil
	}, DefaultIndexerConfig())

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestActivityEnvironment()
	env.RegisterActivity(idx.BulkReindexActivity)
	args := BulkReindexArgs{Workflows: []WorkflowIdentifier{{WorkflowID: "wf", RunID: "run"}}}
	if _, err := env.ExecuteActivity(idx.BulkReindexActivity, args); err != nil {
		t.Fatalf("ExecuteActivity(BulkReindexActivity): %v", err)
	}

	if replays != 1 {
		t.Errorf("replays = %d, want 1", replays)
	}
}

// The dashboards read the success count as the rate of replays, so a check without a replay must stay out of it.
func TestIndexRunAndRecordMetricsCountsUnchangedRun(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	metrics, err := NewIndexerMetrics(provider.Meter("indexer-test"))
	if err != nil {
		t.Fatal(err)
	}
	lastAnalyzedAt := time.Now().Add(-time.Hour)
	run := &IndexerRun{
		WorkflowID:       "wf",
		RunID:            "run",
		WorkflowType:     "script-workflow",
		Status:           "RUNNING",
		StartedAt:        time.Now().Add(-2 * time.Hour),
		LastAnalyzedAt:   &lastAnalyzedAt,
		IndexedByVersion: IndexerVersion,
		HistoryLength:    7,
	}
	idx := NewIndexer(&fakeIndexerStore{}, &fakeTemporalClient{historyLength: 7}, nil, "script-workflow", func(context.Context, *IndexerRun) error {
		return nil
	}, DefaultIndexerConfig())

	if result := idx.indexRunAndRecordMetrics(t.Context(), run, metrics); !result.success {
		t.Fatalf("indexRunAndRecordMetrics: %v", result.err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	results := map[string]int64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != MetricIndexingOperationsTotal {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := dp.Attributes.Value("result")
				results[result.AsString()] += dp.Value
			}
		}
	}
	if want := map[string]int64{"unchanged": 1}; !maps.Equal(results, want) {
		t.Errorf("operations by result = %v, want %v", results, want)
	}
}
