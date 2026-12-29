// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package indexer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

const (
	IndexerWorkflowName = "script-indexer"

	IndexerVersion = 1 // Increment when changing indexing logic

	MaxBatchesPerRun   = 100
	BatchPauseDuration = time.Second
	MaxRetryAttempts   = 3

	defaultIndexRunTimeout            = 2 * time.Minute
	indexBatchActivityWritebackBuffer = 15 * time.Second
)

type IndexBatchArgs struct {
	// BatchSize specifies the number of workflows to index per batch.
	// When zero, uses the default from IndexerConfig.
	BatchSize int `json:"batch_size,omitempty"`

	// MaxBatches specifies the maximum number of batches to process per workflow run.
	// When zero, uses the default (100).
	MaxBatches int `json:"max_batches,omitempty"`
}

type IndexBatchResult struct {
	ProcessedCount int `json:"processed_count"`
}

type IndexBatchActivityArgs struct {
	BatchSize int `json:"batch_size,omitempty"`

	// RunningCooldownCutoff is shared by all batches in one indexer workflow run.
	// When nil, an activity derives it from its scheduling time so retries cannot
	// reselect rows written by an earlier attempt.
	RunningCooldownCutoff *time.Time `json:"running_cooldown_cutoff,omitempty"`

	// SkipPendingCount is set on every batch after the first one of a queue in one
	// indexer workflow run. The pending count only feeds the queue size gauge, so
	// one count per run is enough.
	SkipPendingCount bool `json:"skip_pending_count,omitempty"`
}

type IndexBatchActivityResult struct {
	ProcessedCount        int        `json:"processed_count"`
	RunningCooldownCutoff *time.Time `json:"running_cooldown_cutoff,omitempty"`
}

// WorkflowIdentifier identifies a specific workflow run
type WorkflowIdentifier struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

type IndexerConfig struct {
	BatchSize      int           `json:"batch_size"`
	PollInterval   time.Duration `json:"poll_interval"`
	EnabledScripts []string      `json:"enabled_scripts"`
	RunTimeout     time.Duration `json:"run_timeout"`
}

func DefaultIndexerConfig() IndexerConfig {
	return IndexerConfig{
		BatchSize:    10,
		PollInterval: time.Minute,
		RunTimeout:   defaultIndexRunTimeout,
	}
}

// BulkReindexArgs contains the list of workflow runs to reindex
type BulkReindexArgs struct {
	Workflows []WorkflowIdentifier `json:"workflows"`
}

// BulkReindexResult contains the result of bulk reindexing workflow runs
type BulkReindexResult struct {
	TotalCount   int             `json:"total_count"`
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
	Completed    bool            `json:"completed"`
	InProgress   bool            `json:"in_progress"`
}

// WorkflowError represents an error for a specific workflow
type WorkflowError struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Error      string `json:"error"`
}

const BulkReindexWorkflowName = "bulk-reindex-workflow"

type Indexer struct {
	indexStore     IndexerStore
	indexFn        func(ctx context.Context, run *IndexerRun) error
	config         IndexerConfig
	workflowType   string
	temporalClient client.Client
	retentionStore RetentionStore

	IndexBatchActivityFn       temporalutil.ExecuteActivityFunc[IndexBatchActivityArgs, IndexBatchActivityResult]
	BulkReindexActivityFn      temporalutil.ExecuteActivityFunc[BulkReindexArgs, BulkReindexResult]
	RetentionCleanupActivityFn temporalutil.ExecuteActivityFunc[RetentionCleanupArgs, RetentionCleanupResult]
}

func NewIndexer(
	indexStore IndexerStore,
	temporalClient client.Client,
	retentionStore RetentionStore,
	workflowType string,
	indexFn func(ctx context.Context, run *IndexerRun) error,
	config IndexerConfig,
) *Indexer {
	if config.BatchSize == 0 {
		config.BatchSize = 10
	}
	if config.PollInterval == 0 {
		config.PollInterval = time.Minute
	}
	if config.RunTimeout == 0 {
		config.RunTimeout = defaultIndexRunTimeout
	}

	return &Indexer{
		indexStore:     indexStore,
		indexFn:        indexFn,
		config:         config,
		temporalClient: temporalClient,
		retentionStore: retentionStore,
		workflowType:   workflowType,
	}
}

func (idx *Indexer) IndexerWorkflow(ctx workflow.Context, args IndexBatchArgs) (*IndexBatchResult, error) {
	totalProcessed := 0
	batchCount := 0

	// Use args.MaxBatches if provided, otherwise fall back to default
	maxBatches := args.MaxBatches
	if maxBatches <= 0 {
		maxBatches = MaxBatchesPerRun
	}

	workflow.GetLogger(ctx).Info("Starting indexer run with opportunistic batching",
		"batch_size", args.BatchSize,
		"max_batches", maxBatches,
	)

	activityArgs := IndexBatchActivityArgs{BatchSize: args.BatchSize}
	for batchCount < maxBatches {
		batchCount++

		activityArgs.SkipPendingCount = batchCount > 1
		result, err := idx.IndexBatchActivityFn(ctx, activityArgs).Get(ctx)
		if err != nil {
			workflow.GetLogger(ctx).Error("Batch indexing failed",
				"batch_number", batchCount,
				"error", err,
			)
			return nil, fmt.Errorf("batch %d indexing failed: %w", batchCount, err)
		}

		if result != nil && result.RunningCooldownCutoff != nil {
			activityArgs.RunningCooldownCutoff = result.RunningCooldownCutoff
		}

		if result == nil || result.ProcessedCount == 0 {
			workflow.GetLogger(ctx).Info("No more unindexed workflows found",
				"batches_processed", batchCount,
				"total_processed", totalProcessed,
			)
			break
		}

		totalProcessed += result.ProcessedCount

		workflow.GetLogger(ctx).Debug("Batch completed",
			"batch_number", batchCount,
			"batch_processed", result.ProcessedCount,
			"total_processed", totalProcessed,
		)

		if batchCount < maxBatches && result.ProcessedCount > 0 {
			workflow.Sleep(ctx, BatchPauseDuration)
		}
	}

	workflow.GetLogger(ctx).Info("Indexer run completed",
		"total_batches", batchCount,
		"total_processed", totalProcessed,
	)

	return &IndexBatchResult{ProcessedCount: totalProcessed}, nil
}

// BulkReindexWorkflow is a Temporal workflow that reindexes multiple workflow runs
func (idx *Indexer) BulkReindexWorkflow(ctx workflow.Context, args BulkReindexArgs) (*BulkReindexResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting bulk reindex workflow", "workflow_count", len(args.Workflows))

	result := &BulkReindexResult{
		TotalCount: len(args.Workflows),
		InProgress: true,
		Completed:  false,
	}

	// Register query handler for progress tracking
	err := workflow.SetQueryHandler(ctx, "get_progress", func() (*BulkReindexResult, error) {
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register query handler: %w", err)
	}

	// Process workflows in batches for better progress tracking
	batchSize := MaxBatchesPerRun
	workflows := args.Workflows

	for i := 0; i < len(workflows); i += batchSize {
		end := i + batchSize
		if end > len(workflows) {
			end = len(workflows)
		}

		batch := workflows[i:end]
		batchArgs := BulkReindexArgs{Workflows: batch}

		logger.Info("Processing batch",
			"batch_start", i,
			"batch_end", end,
			"batch_size", len(batch),
		)

		activityResult, activityErr := idx.BulkReindexActivityFn(ctx, batchArgs).Get(ctx)
		if activityErr != nil {
			logger.Error("Failed to execute bulk reindex activity", "error", activityErr)
			// Continue with next batch instead of failing completely
			result.FailedCount += len(batch)
			continue
		}

		// Accumulate results
		result.SuccessCount += activityResult.SuccessCount
		result.FailedCount += activityResult.FailedCount
		result.Errors = append(result.Errors, activityResult.Errors...)

		logger.Info("Batch completed",
			"batch_success", activityResult.SuccessCount,
			"batch_failed", activityResult.FailedCount,
			"total_success", result.SuccessCount,
			"total_failed", result.FailedCount,
		)
	}

	result.InProgress = false
	result.Completed = true

	logger.Info("Bulk reindex workflow completed",
		"total", result.TotalCount,
		"success", result.SuccessCount,
		"failed", result.FailedCount)

	return result, nil
}

// InitActivityMetrics creates metrics from the activity context.
// Returns nil if metrics can't be initialized (which is safe - metrics methods handle nil receiver).
func (idx *Indexer) InitActivityMetrics(ctx context.Context) *IndexerMetrics {
	metricsHandler := activity.GetMetricsHandler(ctx)
	logger := activity.GetLogger(ctx)
	if otelHandler := opentelemetry.ExtractMetricsHandler(metricsHandler); otelHandler != nil {
		meter := otelHandler.GetMeter()
		metrics, err := NewIndexerMetrics(meter)
		if err != nil {
			logger.Error("Failed to initialize indexer metrics", "error", err)
			return nil
		}
		return metrics
	}
	logger.Warn("Metrics handler is not OpenTelemetry type, metrics will be skipped")
	return nil
}

// indexRunResult represents the result of indexing a single workflow run
type indexRunResult struct {
	success bool
	err     error
}

// indexRunAndRecordMetrics indexes a workflow run and records appropriate metrics.
func (idx *Indexer) indexRunAndRecordMetrics(ctx context.Context, run *IndexerRun, metrics *IndexerMetrics) indexRunResult {
	originalLastAnalyzedAt := run.LastAnalyzedAt

	replayed, err := idx.indexWorkflowRun(ctx, run)
	if err != nil {
		return indexRunResult{success: false, err: err}
	}
	if !replayed {
		metrics.RecordIndexingUnchanged(ctx, run.Status, run.MetricAttrs...)
		return indexRunResult{success: true}
	}

	metrics.RecordIndexingSuccess(ctx, run.Status, run.StartedAt, run.CompletedAt, originalLastAnalyzedAt, run.MetricAttrs...)
	return indexRunResult{success: true}
}

// contextForRun builds a tenant-scoped context from the run's TenantUUID.
// When TenantUUID is nil (e.g. pre-migration rows not yet backfilled), the
// original context is returned unchanged and downstream store operations keep
// their existing default-tenant fallback behavior.
func contextForRun(ctx context.Context, run *IndexerRun) context.Context {
	if run == nil || run.TenantUUID == nil {
		return ctx
	}
	return tenantcontext.WithTenantUUIDInContext(ctx, run.TenantUUID.String())
}

// handleIndexingError handles errors during batch indexing, including retry logic and expired workflow detection.
func (idx *Indexer) handleIndexingError(ctx context.Context, run *IndexerRun, err error, metrics *IndexerMetrics) {
	logger := activity.GetLogger(ctx)
	errorMsg := err.Error()
	retries := run.IndexingRetries
	status := run.Status
	completedAt := run.CompletedAt
	now := time.Now()
	errorType := classifyIndexingError(err)

	isNotFound := idx.IsWorkflowNotFoundError(err)
	isTerminal := IsTerminalStatus(run.Status)

	logger.Error("Failed to index run",
		"workflow_id", run.WorkflowID,
		"run_id", run.RunID,
		"current_status", run.Status,
		"error", err,
		"is_not_found", isNotFound,
		"is_terminal", isTerminal,
		"retries", retries,
		"completed_at", completedAt,
		"error_type", errorType,
	)

	if isNotFound {
		if !isTerminal {
			logger.Warn("Workflow no longer exists in Temporal, marking as EXPIRED",
				"workflow_id", run.WorkflowID,
				"run_id", run.RunID,
				"last_known_status", run.Status,
			)
			status = "EXPIRED"
			completedAt = &now
		}
		retries = MaxRetryAttempts
		metrics.RecordIndexingExpired(ctx, run.Status, run.MetricAttrs...)
	} else {
		// A manual reindex can start at the retry limit.
		retries = min(retries+1, MaxRetryAttempts)
		// Preserve the outcome of this run even when the workflow continued in another run.
		hasOutcome := isTerminal || status == "CONTINUED_AS_NEW" || status == "EXPIRED"
		if retries == MaxRetryAttempts && !hasOutcome {
			status = "INDEXING_ERROR"
		}
		metrics.RecordIndexingError(ctx, run.Status, errorType, run.MetricAttrs...)
	}

	runCtx := contextForRun(ctx, run)
	if updateErr := idx.indexStore.UpdateRun(runCtx, run.WorkflowID, run.RunID, &IndexerRunUpdate{
		IndexingError:    &errorMsg,
		IndexingRetries:  retries,
		Status:           status,
		CreatedBy:        run.CreatedBy,
		CompletedAt:      completedAt,
		LastAnalyzedAt:   &now,
		IndexedByVersion: run.IndexedByVersion,
		// This write stores the new indexer version, so only the length makes the next attempt replay.
		HistoryLength: 0,
	}); updateErr != nil {
		logger.Error("Failed to update workflow run after indexing failure",
			"workflow_id", run.WorkflowID,
			"run_id", run.RunID,
			"original_error", err,
			"update_error", updateErr,
		)
	}
}

func (idx *Indexer) timeoutForNextRun(ctx context.Context) (time.Duration, bool) {
	timeout := idx.config.RunTimeout
	if timeout <= 0 {
		timeout = defaultIndexRunTimeout
	}

	deadline, ok := ctx.Deadline()
	if !ok {
		return timeout, true
	}

	remaining := time.Until(deadline)
	if remaining <= indexBatchActivityWritebackBuffer {
		return 0, false
	}

	if maxTimeout := remaining - indexBatchActivityWritebackBuffer; timeout > maxTimeout {
		timeout = maxTimeout
	}
	return timeout, true
}

func (idx *Indexer) IndexBatchActivity(ctx context.Context, args IndexBatchActivityArgs) (*IndexBatchActivityResult, error) {
	logger := activity.GetLogger(ctx)
	metrics := idx.InitActivityMetrics(ctx)

	// Use args.BatchSize if provided, otherwise fall back to config default
	batchSize := args.BatchSize
	if batchSize <= 0 {
		batchSize = idx.config.BatchSize
	}
	runningCooldownCutoff := args.RunningCooldownCutoff
	if runningCooldownCutoff == nil {
		cutoff := activity.GetInfo(ctx).ScheduledTime.Add(-idx.config.PollInterval)
		runningCooldownCutoff = &cutoff
	}

	runs, err := idx.indexStore.GetRunsToIndex(ctx, batchSize, *runningCooldownCutoff)
	if err != nil {
		return nil, fmt.Errorf("failed to get unindexed runs: %w", err)
	}

	// A batch that is not full holds every pending run, so only a full batch needs the count query.
	pendingCount := int64(len(runs))
	if !args.SkipPendingCount {
		if len(runs) >= batchSize {
			pendingCount, err = idx.indexStore.CountPendingIndexing(ctx, *runningCooldownCutoff)
		}
		if err != nil {
			logger.Warn("Failed to count pending indexing", "error", err)
			// Don't fail - this is just for metrics
		} else {
			metrics.RecordWorkflowQueueSize(ctx, "pending", pendingCount)
		}
	}

	if len(runs) == 0 {
		return &IndexBatchActivityResult{
			ProcessedCount:        0,
			RunningCooldownCutoff: runningCooldownCutoff,
		}, nil
	}

	if args.SkipPendingCount {
		logger.Info("Processing batch", "total_found", len(runs), "batch_size", batchSize)
	} else {
		logger.Info("Processing batch", "total_found", len(runs), "total_pending", pendingCount, "batch_size", batchSize)
	}

	// Record batch size metric
	metrics.RecordWorkflowQueueSize(ctx, "batch", int64(len(runs)))

	processed := 0

	for _, run := range runs {
		// We increment all failures and successes here, even if they fail to index, because if it returns zero, then the workflow assumes it's done and will not run the next batch.
		processed++

		runTimeout, ok := idx.timeoutForNextRun(ctx)
		if !ok {
			logger.Warn("Stopping batch before activity deadline to preserve completed work",
				"processed", processed-1,
				"batch_size", len(runs),
			)
			processed--
			break
		}

		runCtx, cancel := context.WithTimeout(ctx, runTimeout)
		result := idx.indexRunAndRecordMetrics(runCtx, run, metrics)
		runTimedOut := errors.Is(runCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()
		if result.err != nil {
			err := result.err
			if runTimedOut {
				err = fmt.Errorf("indexing exceeded per-run timeout %s: %w", runTimeout, result.err)
			}
			idx.handleIndexingError(ctx, run, err, metrics)
		}
	}

	return &IndexBatchActivityResult{
		ProcessedCount:        processed,
		RunningCooldownCutoff: runningCooldownCutoff,
	}, nil
}

// classifyIndexingError categorizes errors for metrics purposes
func classifyIndexingError(err error) string {
	if err == nil {
		return "unknown"
	}
	errMsg := strings.ToLower(err.Error())

	switch {
	case strings.Contains(errMsg, "replay"):
		return "replay_error"
	case strings.Contains(errMsg, "analyze"):
		return "analysis_error"
	case strings.Contains(errMsg, "store") || strings.Contains(errMsg, "database") || strings.Contains(errMsg, "sql"):
		return "database_error"
	case strings.Contains(errMsg, "timeout"):
		return "timeout"
	default:
		return "other"
	}
}

// UpdateRunFromWorkflowExecution populates run.Status, run.CompletedAt, run.CreatedBy from Temporal
// and returns the history length of the run.
func UpdateRunFromWorkflowExecution(ctx context.Context, tc client.Client, run *IndexerRun) (int64, error) {
	desc, err := tc.DescribeWorkflowExecution(ctx, run.WorkflowID, run.RunID)
	if err != nil {
		return 0, err
	}
	run.Status = htmlutil.TemporalStatusString(desc.WorkflowExecutionInfo.Status)
	if desc.WorkflowExecutionInfo.CloseTime != nil {
		t := desc.WorkflowExecutionInfo.CloseTime.AsTime()
		run.CompletedAt = &t
	}
	if sa := desc.WorkflowExecutionInfo.GetSearchAttributes(); sa != nil {
		if payload, ok := sa.GetIndexedFields()["CreatedBy"]; ok {
			var createdBy string
			if err = json.Unmarshal(payload.GetData(), &createdBy); err != nil {
				slog.Warn("failed to unmarshal CreatedBy search attribute", "error", err, "workflow_id", run.WorkflowID, "run_id", run.RunID)
			} else {
				run.CreatedBy = &createdBy
			}
		}
	}
	return desc.WorkflowExecutionInfo.HistoryLength, nil
}

// indexWorkflowRun reports whether it replayed the run. A history with the length of the last
// successful replay gives the same analysis, so the replay runs only for a changed history,
// a new indexer version, or a run with no analysis time.
func (idx *Indexer) indexWorkflowRun(ctx context.Context, run *IndexerRun) (bool, error) {
	now := time.Now()
	storedStatus := run.Status
	newVersion := run.IndexedByVersion != IndexerVersion
	neverAnalyzed := run.LastAnalyzedAt == nil
	run.LastAnalyzedAt = &now
	run.IndexedByVersion = IndexerVersion
	runCtx := contextForRun(ctx, run)

	historyLength, err := UpdateRunFromWorkflowExecution(ctx, idx.temporalClient, run)
	if err != nil {
		return false, fmt.Errorf("failed to describe workflow execution: %w", err)
	}
	replay := newVersion || neverAnalyzed || historyLength != run.HistoryLength
	if replay {
		if err := idx.indexFn(runCtx, run); err != nil {
			return false, err
		}
	} else {
		// Describe has statuses that a replay never gives, so the status of the last replay stays.
		run.Status = storedStatus
	}
	if err := idx.indexStore.UpdateRun(runCtx, run.WorkflowID, run.RunID, &IndexerRunUpdate{
		Status:           run.Status,
		CreatedBy:        run.CreatedBy,
		CompletedAt:      run.CompletedAt,
		LastAnalyzedAt:   run.LastAnalyzedAt,
		IndexedByVersion: run.IndexedByVersion,
		IndexingError:    nil,
		IndexingRetries:  0,
		HistoryLength:    historyLength,
		Analysis:         run.Analysis,
	}); err != nil {
		return false, fmt.Errorf("failed to update workflow run: %w", err)
	}
	// Even a failed write above needs the previous attempt count for error handling.
	run.IndexingError = nil
	run.IndexingRetries = 0
	return replay, nil
}

// IsWorkflowNotFoundError returns true when the workflow no longer exists in
// Temporal and the run should be reclassified as EXPIRED. History may be gone
// because retention expired, the namespace was deleted, or the workflow was
// purged. Replay failures (e.g. TMPRL1100 non-determinism) are NOT matched
// here — the history is still present; what's broken is the replayer, and
// those runs should flow through the normal retry path to INDEXING_ERROR.
func (idx *Indexer) IsWorkflowNotFoundError(err error) bool {
	return core.IsUnresolvedWorkflowTarget(err)
}

// IsTerminalStatus checks if a workflow status is terminal (won't change).
func IsTerminalStatus(status string) bool {
	switch status {
	case "COMPLETED", "FAILED", "TERMINATED", "CANCELED", "TIMED_OUT":
		return true
	default:
		return false
	}
}

// BulkReindexActivity reindexes specific workflow runs by their workflow_id and run_id
func (idx *Indexer) BulkReindexActivity(ctx context.Context, args BulkReindexArgs) (*BulkReindexResult, error) {
	logger := activity.GetLogger(ctx)
	metrics := idx.InitActivityMetrics(ctx)

	result := &BulkReindexResult{
		TotalCount: len(args.Workflows),
	}

	logger.Info("Starting bulk reindex", "workflow_count", len(args.Workflows))

	for _, wfID := range args.Workflows {
		run, err := idx.indexStore.GetIndexerRun(ctx, wfID.WorkflowID, wfID.RunID)
		if err != nil {
			logger.Error("Failed to get workflow run for reindex",
				"workflow_id", wfID.WorkflowID,
				"run_id", wfID.RunID,
				"error", err,
			)
			result.FailedCount++
			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wfID.WorkflowID,
				RunID:      wfID.RunID,
				Error:      err.Error(),
			})
			continue
		}

		// A manual reindex always replays.
		run.HistoryLength = 0
		indexResult := idx.indexRunAndRecordMetrics(ctx, run, metrics)
		if indexResult.err != nil {
			idx.handleIndexingError(ctx, run, indexResult.err, metrics)
			result.FailedCount++
			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wfID.WorkflowID,
				RunID:      wfID.RunID,
				Error:      indexResult.err.Error(),
			})
			continue
		}

		result.SuccessCount++
	}

	return result, nil
}
