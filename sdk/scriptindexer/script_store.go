// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

func workflowRunToIndexerRun(run *store.WorkflowRun) *indexer.IndexerRun {
	return &indexer.IndexerRun{
		ID:               run.ID,
		TenantUUID:       &run.TenantUUID,
		WorkflowID:       run.WorkflowID,
		RunID:            run.RunID,
		WorkflowType:     "script-workflow",
		Status:           run.Status,
		StartedAt:        run.StartedAt,
		CompletedAt:      run.CompletedAt,
		CreatedBy:        run.CreatedBy,
		LastAnalyzedAt:   run.LastAnalyzedAt,
		IndexedByVersion: run.IndexedByVersion,
		IndexingError:    run.IndexingError,
		IndexingRetries:  run.IndexingRetries,
		SkipIndexing:     run.SkipIndexing,
		HistoryLength:    run.HistoryLength,
		MetricAttrs: []attribute.KeyValue{
			attribute.String("workflow_type", "script-workflow"),
			attribute.String("script_name", run.ScriptName),
		},
	}
}

type ScriptStore struct {
	mainStore store.Store   // For shared operations like GetWorkflowRun
	pool      *pgxpool.Pool // For specialized scriptindexer operations
}

const (
	bulkEventInsertBatchSize  = 500
	bulkEventInsertBatchBytes = 16 << 20
	bulkSkipIndexingBatchSize = 100
)

func shouldFlushEventInsertBatch(rowCount, batchBytes, nextRowBytes int) bool {
	return rowCount > 0 && (rowCount >= bulkEventInsertBatchSize || batchBytes+nextRowBytes > bulkEventInsertBatchBytes)
}

func eventInsertBatchAtLimit(rowCount, batchBytes int) bool {
	return rowCount >= bulkEventInsertBatchSize || batchBytes >= bulkEventInsertBatchBytes
}

func workflowEventInsertBytes(event *WorkflowEvent) int {
	size := len(event.EventData) + len(event.TimingInfo)
	for _, value := range []*string{event.FunctionName, event.ActivityType, event.Position} {
		if value != nil {
			size += len(*value)
		}
	}
	return size
}

func NewScriptStore(mainStore store.Store, pool *pgxpool.Pool) *ScriptStore {
	return &ScriptStore{mainStore: mainStore, pool: pool}
}

// updateRunAnalysisSet assigns the script fields that a replay found. The run moves to the
// tenant of its script.
const updateRunAnalysisSet = `
			script_id          = @script_id,
			script_sha256      = @script_sha256,
			workflow_name      = @workflow_name,
			tenant_uuid        = COALESCE(
				(SELECT tenant_uuid FROM scripts WHERE id = @script_id),
				tenant_uuid
			),`

// UpdateRun writes indexing state, and the script fields of a replay, back to script_workflow_runs.
func (s *ScriptStore) UpdateRun(ctx context.Context, workflowID, runID string, update *indexer.IndexerRunUpdate) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	analysisSet := ""
	if update.Analysis != nil {
		analysisSet = updateRunAnalysisSet
	}
	query := `
		UPDATE script_workflow_runs SET` + analysisSet + `
			status             = @status,
			completed_at       = @completed_at,
			created_by         = @created_by,
			last_analyzed_at   = @last_analyzed_at,
			indexed_by_version = @indexed_by_version,
			indexing_error     = @indexing_error,
			indexing_retries   = @indexing_retries,
			history_length     = @history_length,
			updated_at         = NOW()
		WHERE workflow_id = @workflow_id AND run_id = @run_id
		  AND tenant_uuid = @tenant_uuid`

	args := pgx.NamedArgs{
		"workflow_id":        workflowID,
		"run_id":             runID,
		"status":             update.Status,
		"completed_at":       update.CompletedAt,
		"created_by":         update.CreatedBy,
		"last_analyzed_at":   update.LastAnalyzedAt,
		"indexed_by_version": update.IndexedByVersion,
		"indexing_error":     update.IndexingError,
		"indexing_retries":   update.IndexingRetries,
		"history_length":     update.HistoryLength,
		"tenant_uuid":        tenantUUID,
	}
	if update.Analysis != nil {
		args["script_id"] = update.Analysis.ScriptID
		args["script_sha256"] = update.Analysis.ScriptSHA256
		args["workflow_name"] = update.Analysis.WorkflowName
	}

	_, err := s.pool.Exec(ctx, query, args)
	return err
}

func (s *ScriptStore) GetMaxSequenceID(ctx context.Context, workflowRunID int64) (int, error) {
	query := `
		SELECT COALESCE(MAX(sequence_id), 0)
		FROM script_workflow_events
		WHERE workflow_run_id = @workflow_run_id`

	args := pgx.NamedArgs{"workflow_run_id": workflowRunID}

	var maxSeq int
	err := s.pool.QueryRow(ctx, query, args).Scan(&maxSeq)
	if err != nil {
		return 0, fmt.Errorf("failed to get max sequence ID: %w", err)
	}
	return maxSeq, nil
}

// BulkInsertNewEvents converts and inserts only spooled events with sequence IDs higher than existing ones.
func (s *ScriptStore) BulkInsertNewEvents(ctx context.Context, workflowRunID int64, analysisLog *scriptworkflow.AnalysisLog) error {
	if analysisLog.EventCount() == 0 {
		return nil
	}

	maxExistingSeq, err := s.GetMaxSequenceID(ctx, workflowRunID)
	if err != nil {
		return fmt.Errorf("failed to get max sequence ID: %w", err)
	}

	// Keep all bounded COPY batches in one transaction so a spool read or any
	// batch failure cannot leave a partially indexed analysis log.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin event insert transaction: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	columns := []string{
		"workflow_run_id", "sequence_id", "event_type",
		"event_data", "timing_info", "function_name",
		"activity_type", "position", "parent_sequence_id",
		"event_timestamp",
	}
	rows := make([][]any, 0, bulkEventInsertBatchSize)
	batchBytes := 0
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		if _, copyErr := tx.CopyFrom(
			ctx,
			pgx.Identifier{"script_workflow_events"},
			columns,
			pgx.CopyFromRows(rows),
		); copyErr != nil {
			return fmt.Errorf("failed to copy event batch: %w", copyErr)
		}
		rows = make([][]any, 0, bulkEventInsertBatchSize)
		batchBytes = 0
		return nil
	}

	err = analysisLog.ForEachEventContext(ctx, func(event scriptworkflow.Event, eventData json.RawMessage) error {
		if event.GetSequenceID() <= maxExistingSeq {
			return nil
		}

		dbEvent, convertErr := convertAnalysisEventToDBEvent(workflowRunID, event, eventData)
		if convertErr != nil {
			return convertErr
		}

		dbEvent.EventData, convertErr = sanitizeJSONBytes(dbEvent.EventData)
		if convertErr != nil {
			return fmt.Errorf("event %d: %w", dbEvent.SequenceID, convertErr)
		}

		row := []any{
			dbEvent.WorkflowRunID, dbEvent.SequenceID, dbEvent.EventType,
			dbEvent.EventData, dbEvent.TimingInfo, dbEvent.FunctionName,
			dbEvent.ActivityType, dbEvent.Position, dbEvent.ParentSequenceID,
			dbEvent.EventTimestamp,
		}
		rowBytes := workflowEventInsertBytes(dbEvent)
		if shouldFlushEventInsertBatch(len(rows), batchBytes, rowBytes) {
			if flushErr := flush(); flushErr != nil {
				return flushErr
			}
		}
		rows = append(rows, row)
		batchBytes += rowBytes
		if eventInsertBatchAtLimit(len(rows), batchBytes) {
			return flush()
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to read analysis events: %w", err)
	}

	if flushErr := flush(); flushErr != nil {
		return flushErr
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit event inserts: %w", err)
	}
	return nil
}

func (s *ScriptStore) GetWorkflowRun(ctx context.Context, workflowID, runID string) (*store.WorkflowRun, error) {
	return s.mainStore.GetWorkflowRun(ctx, workflowID, runID)
}

func (s *ScriptStore) GetIndexerRun(ctx context.Context, workflowID, runID string) (*indexer.IndexerRun, error) {
	run, err := s.GetWorkflowRun(ctx, workflowID, runID)
	if err != nil {
		return nil, err
	}
	return workflowRunToIndexerRun(run), nil
}

// runsToIndexWhereClause is the shared WHERE clause for identifying workflows that need indexing.
// @running_cooldown_cutoff limits how often RUNNING workflows are re-analyzed.
// Changes here need a matching change to idx_script_workflow_runs_index_candidates, or the
// candidate lookup stops using it.
const runsToIndexWhereClause = `
		-- Exclude workflows marked to skip indexing (e.g., high-frequency internal workflows)
		-- Note: Manual re-indexing from the UI bypasses this filter
		WHERE skip_indexing = FALSE
		-- Exclude workflows that have exceeded max indexing retries
		-- EXCEPT for workflows with "not found" errors (likely expired from Temporal)
		AND (
			indexing_retries < @max_retries
			OR indexing_error LIKE '%not found%'
		)
		-- never analyzed, running after cooldown, completed after last analysis run
		AND (
			last_analyzed_at IS NULL
			OR (status = 'RUNNING' AND last_analyzed_at < @running_cooldown_cutoff)
			OR completed_at > last_analyzed_at
		)`

const runsToIndexQuery = `
		SELECT id, tenant_uuid, workflow_id, run_id, script_name, status, started_at, completed_at, created_by,
		       last_analyzed_at, indexed_by_version, indexing_error, indexing_retries, skip_indexing, history_length
		FROM script_workflow_runs ` + runsToIndexWhereClause + `
		ORDER BY last_analyzed_at ASC NULLS FIRST
		LIMIT @limit`

func (s *ScriptStore) GetRunsToIndex(ctx context.Context, limit int, runningCooldownCutoff time.Time) ([]*indexer.IndexerRun, error) {
	args := pgx.NamedArgs{
		"limit":                   limit,
		"max_retries":             indexer.MaxRetryAttempts,
		"running_cooldown_cutoff": runningCooldownCutoff,
	}

	rows, err := s.pool.Query(ctx, runsToIndexQuery, args)
	if err != nil {
		return nil, err
	}

	rawRuns, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByNameLax[store.WorkflowRun])
	if err != nil {
		return nil, err
	}

	result := make([]*indexer.IndexerRun, len(rawRuns))
	for i, r := range rawRuns {
		result[i] = workflowRunToIndexerRun(r)
	}
	return result, nil
}

// CountPendingIndexing returns the total count of workflows waiting to be indexed
// across all tenants. This is a system-level metric used by the indexer, not a
// user-facing query, so no tenant filtering is applied.
func (s *ScriptStore) CountPendingIndexing(ctx context.Context, runningCooldownCutoff time.Time) (int64, error) {
	query := `SELECT COUNT(*) FROM script_workflow_runs` + runsToIndexWhereClause

	args := pgx.NamedArgs{
		"max_retries":             indexer.MaxRetryAttempts,
		"running_cooldown_cutoff": runningCooldownCutoff,
	}

	var count int64
	err := s.pool.QueryRow(ctx, query, args).Scan(&count)
	if err != nil {
		return 0, err
	}

	return count, nil
}

type InProgressFunction struct {
	WorkflowID      string     `db:"workflow_id"`
	RunID           string     `db:"run_id"`
	ScriptName      string     `db:"script_name"`
	FunctionName    string     `db:"function_name"`
	Position        *string    `db:"position"`
	CallTimestamp   *time.Time `db:"call_timestamp"`
	WorkflowStarted time.Time  `db:"workflow_started"`
}

type InProgressActivity struct {
	WorkflowID      string     `db:"workflow_id"`
	RunID           string     `db:"run_id"`
	ScriptName      string     `db:"script_name"`
	ActivityType    string     `db:"activity_type"`
	StartTimestamp  *time.Time `db:"start_timestamp"`
	WorkflowStarted time.Time  `db:"workflow_started"`
}

type RunningWorkflowStatus struct {
	WorkflowID              string     `db:"workflow_id"`
	RunID                   string     `db:"run_id"`
	PreviousRunID           *string    `db:"previous_run_id"`
	ScriptName              string     `db:"script_name"`
	WorkflowName            *string    `db:"workflow_name"`
	StartedAt               time.Time  `db:"started_at"`
	CompletedAt             *time.Time `db:"completed_at"`
	CreatedBy               *string    `db:"created_by"`
	Status                  string     `db:"status"`
	LatestFunctionName      *string    `db:"latest_function_name"`
	LatestFunctionTimestamp *time.Time `db:"latest_function_timestamp"`
	LatestFunctionEventData []byte     `db:"latest_function_event_data"`
	VersionsBehind          *int       `db:"versions_behind"`
	ScriptCreatedAt         *time.Time `db:"script_created_at"`
	ScriptTags              []string   `db:"script_tags"`
	RuntimeSeconds          int        `db:"runtime_seconds"`
	IndexingError           *string    `db:"indexing_error"`
	IndexingRetries         int        `db:"indexing_retries"`
}

// IsCurrentVersion returns true if this workflow is running the latest version
func (r *RunningWorkflowStatus) IsCurrentVersion() bool {
	return r.VersionsBehind != nil && *r.VersionsBehind == 0
}

// IsBehindLatest returns true if this workflow is running an older version
func (r *RunningWorkflowStatus) IsBehindLatest() bool {
	return r.VersionsBehind != nil && *r.VersionsBehind > 0
}

// VersionStatus returns a human-readable version status
func (r *RunningWorkflowStatus) VersionStatus() string {
	if r.VersionsBehind == nil {
		return "Unknown Script"
	}
	if *r.VersionsBehind == 0 {
		return "Current"
	}
	return fmt.Sprintf("%d versions behind", *r.VersionsBehind)
}

// VersionsBehindInt returns the versions behind as an int (0 if nil/unknown)
func (r *RunningWorkflowStatus) VersionsBehindInt() int {
	if r.VersionsBehind == nil {
		return -1 // Use -1 to indicate unknown
	}
	return *r.VersionsBehind
}

// IsUnknownScript returns true if the script is not found in the scripts table
func (r *RunningWorkflowStatus) IsUnknownScript() bool {
	return r.VersionsBehind == nil
}

// RuntimeDisplay returns a formatted runtime string using htmlutil.FormatDuration
func (r *RunningWorkflowStatus) RuntimeDisplay() string {
	duration := time.Duration(r.RuntimeSeconds) * time.Second
	return htmlutil.FormatDuration(duration)
}

// IsCompleted returns true if the workflow has completed
func (r *RunningWorkflowStatus) IsCompleted() bool {
	return r.CompletedAt != nil
}

// StatusDisplay returns a human-readable status with runtime context
func (r *RunningWorkflowStatus) StatusDisplay() string {
	if r.IsCompleted() {
		return fmt.Sprintf("completed in %s", r.RuntimeDisplay())
	}
	return fmt.Sprintf("running for %s", r.RuntimeDisplay())
}

// LatestFunctionCall returns a Starlark-style formatted function call
func (r *RunningWorkflowStatus) LatestFunctionCall() string {
	if r.LatestFunctionName == nil {
		return "No functions recorded"
	}

	// If we have event data, try to parse it for arguments
	if len(r.LatestFunctionEventData) > 0 {
		var event scriptworkflow.FunctionCallEvent
		if err := json.Unmarshal(r.LatestFunctionEventData, &event); err == nil {
			return formatStarlarkFunctionCall(event.Details)
		}
	}

	// Fallback to just the function name
	return fmt.Sprintf("%s(...)", *r.LatestFunctionName)
}

// formatStarlarkFunctionCall formats a function call in Starlark style
func formatStarlarkFunctionCall(details scriptworkflow.FunctionCallDetails) string {
	result := details.FunctionName + "("

	// Add positional arguments
	var parts []string
	for _, arg := range details.Args {
		parts = append(parts, formatStarlarkValue(arg))
	}

	// Add keyword arguments
	for key, value := range wfutil.Iterate(details.Kwargs) {
		parts = append(parts, fmt.Sprintf("%s=%s", key, formatStarlarkValue(value)))
	}

	// Limit total length and number of arguments for readability
	if len(parts) > 3 {
		parts = parts[:3]
		parts = append(parts, "...")
	}

	result += strings.Join(parts, ", ") + ")"

	// Truncate if too long
	if len(result) > 80 {
		result = result[:77] + "..."
	}

	return result
}

// formatStarlarkValue formats a Go value as it would appear in Starlark
func formatStarlarkValue(value any) string {
	switch v := value.(type) {
	case string:
		if len(v) > 20 {
			return fmt.Sprintf(`"%s..."`, v[:17])
		}
		return fmt.Sprintf(`"%s"`, v)
	case int, int32, int64:
		return fmt.Sprintf("%v", v)
	case float32, float64:
		return fmt.Sprintf("%.2f", v)
	case bool:
		if v {
			return "True"
		}
		return "False"
	case nil:
		return "None"
	case []any:
		if len(v) == 0 {
			return "[]"
		} else if len(v) == 1 {
			return fmt.Sprintf("[%s]", formatStarlarkValue(v[0]))
		}
		return fmt.Sprintf("[%s, ...]", formatStarlarkValue(v[0]))
	case map[string]any:
		if len(v) == 0 {
			return "{}"
		}
		// Show first key-value pair
		for key, val := range v {
			return fmt.Sprintf(`{"%s": %s, ...}`, key, formatStarlarkValue(val))
		}
		return "{...}"
	default:
		return "..."
	}
}

func (s *ScriptStore) GetRecentRuns(ctx context.Context, limit int) ([]*store.WorkflowRun, error) {
	query := `
		SELECT id, tenant_uuid, workflow_id, run_id, previous_run_id, script_id, script_name, script_sha256, workflow_name, created_by,
		       execution_metadata, started_at, completed_at, status, indexed_by_version,
		       script_workflow_indexed_at, last_analyzed_at, indexing_error, indexing_retries,
		       created_at, updated_at, skip_indexing, history_length
		FROM script_workflow_runs
		WHERE tenant_uuid = @tenant_uuid
		ORDER BY COALESCE(completed_at, started_at) DESC
		LIMIT @limit`

	args := pgx.NamedArgs{
		"limit":       limit,
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[store.WorkflowRun])
}

// GetWorkflowEvents retrieves all events for a workflow run, filtered by tenant.
// Uses a single query joining through script_workflow_runs for consistent tenant isolation.
func (s *ScriptStore) GetWorkflowEvents(ctx context.Context, workflowID, runID string) ([]*WorkflowEvent, error) {
	query := `
		SELECT e.id, e.workflow_run_id, e.sequence_id, e.event_type, e.event_data, e.timing_info,
		       e.function_name, e.activity_type, e.position, e.parent_sequence_id, e.event_timestamp,
		       e.created_at
		FROM script_workflow_events e
		INNER JOIN script_workflow_runs r ON r.id = e.workflow_run_id
		WHERE r.workflow_id = @workflow_id AND r.run_id = @run_id
		  AND r.tenant_uuid = @tenant_uuid
		ORDER BY e.sequence_id ASC`

	args := pgx.NamedArgs{
		"workflow_id": workflowID,
		"run_id":      runID,
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[WorkflowEvent])
}

// WorkflowRunsOptions contains options for filtering and paginating workflow runs
type WorkflowRunsOptions struct {
	WorkflowID          string   // Filter by workflow ID (SLURM syntax partial match)
	ScriptName          string   // Filter by script name (partial match)
	WorkflowName        string   // Filter by workflow name (partial match)
	CreatedBy           string   // Filter by created_by (regex partial match)
	ScriptTags          []string // Filter by script tags (exact AND match)
	LatestFunction      string   // Filter by latest function name (partial match)
	VersionStatus       string   // Filter by version status: "current", "behind", "unknown"
	WorkflowStatus      string   // Filter by workflow status: "RUNNING", "COMPLETED", "FAILED", etc.
	IndexingErrorFilter string   // Filter by indexing error: "has_error", "no_error"
	Page                int      // Page number (1-based)
	PageSize            int      // Number of items per page
	SortColumn          string   // Column to sort by (default: started_at)
	SortDir             string   // Sort direction: "asc" or "desc" (default: desc)
}

// WorkflowRunsResult contains the results and pagination info
type WorkflowRunsResult struct {
	Workflows  []*RunningWorkflowStatus
	TotalCount int
}

// GetScriptTagOptions returns distinct script tags for the current tenant.
func (s *ScriptStore) GetScriptTagOptions(ctx context.Context) ([]string, error) {
	query := `
		SELECT DISTINCT script_tag.tag
		FROM scripts
		CROSS JOIN LATERAL unnest(tags) AS script_tag(tag)
		WHERE archived_at IS NULL
		  AND tenant_uuid = @tenant_uuid
		  AND script_tag.tag != ''
		ORDER BY script_tag.tag`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// GetWorkflowRuns returns workflow runs with filtering and pagination
func (s *ScriptStore) GetWorkflowRuns(ctx context.Context, opts WorkflowRunsOptions) (*WorkflowRunsResult, error) {
	// Set defaults
	if opts.Page < 1 {
		opts.Page = 1
	}
	if opts.PageSize < 1 {
		opts.PageSize = 50
	}

	// Validate and build sort clause
	validSortColumns := map[string]bool{
		"workflow_id":   true,
		"script_name":   true,
		"workflow_name": true,
		"created_by":    true,
		"started_at":    true,
		"status":        true,
	}
	sortColumn := "started_at"
	if opts.SortColumn != "" && validSortColumns[opts.SortColumn] {
		sortColumn = opts.SortColumn
	}
	sortDir := "DESC"
	if opts.SortDir == "asc" {
		sortDir = "ASC"
	}
	orderByClause := sortColumn + " " + sortDir

	// When filtering by latest function, join LATERAL in filtered_runs so the count and data both use the same filter.
	var latestFunctionLateralJoin string
	if opts.LatestFunction != "" {
		latestFunctionLateralJoin = `
			LEFT JOIN LATERAL (
				SELECT e.function_name
				FROM script_workflow_events e
				WHERE e.workflow_run_id = r.id AND e.event_type = 'FunctionCall'
				ORDER BY e.sequence_id DESC
				LIMIT 1
			) lf ON true`
	}

	// *** IMPORTANT: ***
	// When changing this query or indexes, run EXPLAIN (ANALYZE, BUFFERS) in production database to understand
	// and optimize the execution plan, especially at scale (e.g. 100K+ workflow runs).
	baseQuery := `
		WITH script_versions AS (
			-- Get all script versions with ranking (0 = latest, 1 = one behind, etc.)
			-- Tenant-filtered so version comparison is correct per-tenant
			SELECT
				id as script_id,
				name as script_name,
				contents_sha256 as script_sha256,
				created_at as script_created_at,
				tags as script_tags,
				ROW_NUMBER() OVER (PARTITION BY name ORDER BY created_at DESC) - 1 as versions_behind
			FROM scripts
			WHERE archived_at IS NULL
			  AND tenant_uuid = @tenant_uuid
		),
		filtered_runs AS (
			-- Filter workflows FIRST to reduce dataset
			SELECT
				r.id,
				r.workflow_id,
				r.run_id,
				r.previous_run_id as previous_run_id,
				r.script_id,
				r.script_name,
				r.workflow_name,
				r.started_at,
				r.completed_at,
				r.created_by,
				r.status,
				r.indexing_error,
				r.indexing_retries,
				CASE
					WHEN r.completed_at IS NOT NULL THEN
						EXTRACT(EPOCH FROM (r.completed_at - r.started_at))::int
					ELSE
						EXTRACT(EPOCH FROM (NOW() - r.started_at))::int
				END as runtime_seconds
			FROM script_workflow_runs r` + latestFunctionLateralJoin + `
			WHERE r.script_name IS NOT NULL
			  AND r.script_name != 'pending-analysis'
			  AND r.tenant_uuid = @tenant_uuid`

	// Build WHERE conditions and arguments
	var conditions []string
	var versionConditions []string
	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	// Workflow ID filter
	if opts.WorkflowID != "" {
		nf, err := slurmutil.NewNodeListFilter(opts.WorkflowID)
		if err != nil {
			return nil, err
		}
		filterCond, filterArgs := nf.SQLCondition("r.workflow_id", "workflow_id_filter")
		conditions = append(conditions, filterCond)
		maps.Copy(args, filterArgs)
	}

	// Workflow status filter (empty means show all statuses)
	if opts.WorkflowStatus != "" {
		conditions = append(conditions, "r.status = @workflow_status")
		args["workflow_status"] = opts.WorkflowStatus
	}

	// Script name filter
	if opts.ScriptName != "" {
		conditions = append(conditions, "r.script_name ~* @script_name_filter")
		args["script_name_filter"] = opts.ScriptName
	}

	// Workflow name filter
	if opts.WorkflowName != "" {
		conditions = append(conditions, "r.workflow_name ~* @workflow_name_filter")
		args["workflow_name_filter"] = opts.WorkflowName
	}

	// Created by filter
	if opts.CreatedBy != "" {
		conditions = append(conditions, "r.created_by ~* @created_by_filter")
		args["created_by_filter"] = opts.CreatedBy
	}

	// Indexing error filter
	if opts.IndexingErrorFilter != "" {
		switch opts.IndexingErrorFilter {
		case "has_error":
			conditions = append(conditions, "r.indexing_error IS NOT NULL")
		case "no_error":
			conditions = append(conditions, "r.indexing_error IS NULL")
		}
	}

	// Latest function filter: applied in filtered_runs so count and data both see the same set.
	if opts.LatestFunction != "" {
		conditions = append(conditions, "lf.function_name IS NOT NULL AND lf.function_name ~* @latest_function_filter")
		args["latest_function_filter"] = opts.LatestFunction
	}

	// Add conditions to filtered_runs CTE
	if len(conditions) > 0 {
		baseQuery += " AND " + strings.Join(conditions, " AND ")
	}

	baseQuery += `
		),
		filtered_runs_with_versions AS (
			-- Join with script versions to get version status
			SELECT
				fr.id,
				fr.workflow_id,
				fr.run_id,
				fr.previous_run_id,
				fr.script_id,
				fr.script_name,
				fr.workflow_name,
				fr.started_at,
				fr.completed_at,
				fr.created_by,
				fr.status,
				fr.indexing_error,
				fr.indexing_retries,
				fr.runtime_seconds,
				sv.versions_behind,
				sv.script_created_at,
				COALESCE(sv.script_tags, ARRAY[]::text[]) as script_tags
			FROM filtered_runs fr
			LEFT JOIN script_versions sv ON fr.script_id = sv.script_id`

	// Version status filter - applied after the join with script_versions
	if opts.VersionStatus != "" {
		switch opts.VersionStatus {
		case "current":
			versionConditions = append(versionConditions, "sv.versions_behind = 0")
		case "behind":
			versionConditions = append(versionConditions, "sv.versions_behind > 0")
		case "unknown":
			versionConditions = append(versionConditions, "sv.versions_behind IS NULL")
		}
	}

	if len(opts.ScriptTags) > 0 {
		versionConditions = append(versionConditions, "COALESCE(sv.script_tags, ARRAY[]::text[]) @> @script_tags")
		args["script_tags"] = opts.ScriptTags
	}

	if len(versionConditions) > 0 {
		baseQuery += " WHERE " + strings.Join(versionConditions, " AND ")
	}

	baseQuery += fmt.Sprintf(`
		),
		paginated_runs AS (
			-- Apply pagination BEFORE the expensive LATERAL join
			-- This reduces LATERAL lookups from potentially thousands to just the page size
			SELECT *
			FROM filtered_runs_with_versions
			ORDER BY %s
			LIMIT @limit OFFSET @offset
		),
		latest_function_calls AS (
			-- LATERAL JOIN: Allows a subquery to reference columns from the outer query.
			-- Think of it as a for-each loop: for each row in paginated_runs (pr),
			-- PostgreSQL executes the subquery with access to pr.id.
			--
			-- This enables PostgreSQL to use indexes efficiently - instead of joining
			-- all events with all workflows and sorting, it does targeted index lookups
			-- per workflow. For N workflows with M events each, this transforms the
			-- operation from O(N*M) to O(N * log M).
			--
			-- By paginating BEFORE this join, we only do LATERAL lookups for the workflows
			-- actually being displayed (e.g., 50) instead of all matching workflows (e.g., 1610).
			SELECT
				pr.workflow_id,
				pr.run_id,
				pr.previous_run_id,
				pr.script_name,
				pr.workflow_name,
				pr.started_at,
				pr.completed_at,
				pr.created_by,
				pr.status,
				pr.indexing_error,
				pr.indexing_retries,
				pr.runtime_seconds,
				pr.versions_behind,
				pr.script_created_at,
				pr.script_tags,
				lf.function_name as latest_function_name,
				lf.event_timestamp as latest_function_timestamp,
				lf.event_data as latest_function_event_data
			FROM paginated_runs pr
			LEFT JOIN LATERAL (
				SELECT function_name, event_timestamp, event_data
				FROM script_workflow_events
				WHERE event_type = 'FunctionCall'
				  AND workflow_run_id = pr.id
				ORDER BY sequence_id DESC
				LIMIT 1
			) lf ON true
		)`, orderByClause)

	// Count query for pagination (no LATERAL join needed for counting)
	countQuery := `
		SELECT COUNT(*) FROM filtered_runs_with_versions
	`

	// Data query - just select from the final CTE
	dataQuery := baseQuery + fmt.Sprintf(`
		SELECT * FROM latest_function_calls
		ORDER BY %s
	`, orderByClause)

	// Add pagination args
	args["limit"] = opts.PageSize
	args["offset"] = (opts.Page - 1) * opts.PageSize

	// Execute count query
	var totalCount int
	if err := s.pool.QueryRow(ctx, baseQuery+countQuery, args).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("failed to get total count: %w", err)
	}

	// Execute data query
	rows, err := s.pool.Query(ctx, dataQuery, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query running workflows: %w", err)
	}

	workflows, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[RunningWorkflowStatus])
	if err != nil {
		return nil, fmt.Errorf("failed to collect workflows: %w", err)
	}

	return &WorkflowRunsResult{
		Workflows:  workflows,
		TotalCount: totalCount,
	}, nil
}

// PostgreSQL jsonb cannot store NUL. Consume escaped backslashes in pairs so
// literal text like `\\u0000` survives intact in both keys and values.
var jsonNULReplacer = strings.NewReplacer(`\\`, `\\`, `\u0000`, "[CTRL]")

func sanitizeJSONBytes(data []byte) ([]byte, error) {
	if !bytes.Contains(data, []byte(`\u0000`)) {
		return data, nil
	}
	input := string(data)
	clean := jsonNULReplacer.Replace(input)
	if clean == input {
		return data, nil
	}
	// jsonb silently keeps only the last value for duplicate object keys.
	// Check the rewritten names before COPY, including equivalent JSON escapes.
	result := []byte(clean)
	if !jsontext.Value(result).IsValid() {
		return nil, fmt.Errorf("invalid JSON or duplicate object key after NUL replacement")
	}
	return result, nil
}

// ModuleFunctionStats represents success rate statistics for a module function
type ModuleFunctionStats struct {
	FunctionName     string          `json:"function_name" db:"function_name"`
	TotalInvocations int64           `json:"total_invocations" db:"total_invocations"`
	TotalSuccess     int64           `json:"total_success" db:"total_success"`
	TotalError       int64           `json:"total_error" db:"total_error"`
	SuccessRate      float64         `json:"success_rate" db:"success_rate"`
	TimeSeries       json.RawMessage `json:"time_series" db:"time_series" swaggertype:"object"`
}

// TimeSeriesBucket represents a single time bucket in the time series
type TimeSeriesBucket struct {
	Time        time.Time `json:"time"`
	Total       int64     `json:"total"`
	Success     int64     `json:"success"`
	Error       int64     `json:"error"`
	SuccessRate float64   `json:"success_rate"`
}

func scriptIndexerRunFilterArgs(ctx context.Context, scriptName, workflowName string) (pgx.NamedArgs, string) {
	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	filters := []string{"r.tenant_uuid = @tenant_uuid"}
	if scriptName != "" {
		filters = append(filters, "r.script_name = @script_name")
		args["script_name"] = scriptName
	}
	if workflowName != "" {
		filters = append(filters, "r.workflow_name = @workflow_name")
		args["workflow_name"] = workflowName
	}

	return args, "\n\t\t\t  AND " + strings.Join(filters, "\n\t\t\t  AND ")
}

// GetModuleFunctionStats returns success rate statistics for all module functions
// over the specified time window with hourly time series data.
// bucketSize should be 'hour' or 'day'.
// Optional scriptName and workflowName filters narrow results to specific scripts/workflows.
func (s *ScriptStore) GetModuleFunctionStats(ctx context.Context, timeWindow time.Duration, bucketSize, scriptName, workflowName string) ([]*ModuleFunctionStats, error) {
	if bucketSize != "hour" && bucketSize != "day" {
		bucketSize = "hour"
	}

	// Always join script_workflow_runs for consistent tenant filtering, matching
	// GetFunctionErrors and using the resolved concrete tenant scope.
	args, filterClause := scriptIndexerRunFilterArgs(ctx, scriptName, workflowName)
	args["time_window"] = timeWindow

	fromClause := `FROM script_workflow_events e
			INNER JOIN script_workflow_runs r ON r.id = e.workflow_run_id
			CROSS JOIN time_bounds tb`

	query := fmt.Sprintf(`
		WITH time_bounds AS (
			SELECT
				NOW() - @time_window::interval AS start_time,
				NOW() AS end_time
		),
		target_function_calls AS (
			-- Get all module.function pattern calls that completed
			SELECT
				e.function_name,
				e.event_timestamp,
				date_trunc('%s', e.event_timestamp) AS time_bucket,
				outcome.event_type AS outcome_type
			%s
			INNER JOIN script_workflow_events outcome
				ON outcome.workflow_run_id = e.workflow_run_id
				AND outcome.parent_sequence_id = e.sequence_id
				AND outcome.event_type IN ('FunctionReturn', 'FunctionError')
			WHERE e.event_type = 'FunctionCall'
			  AND e.event_timestamp >= tb.start_time
			  AND e.event_timestamp <= tb.end_time
			  AND e.function_name IS NOT NULL
			  AND e.function_name ~ '^[a-zA-Z0-9_]+\.[a-zA-Z0-9_]+$'%s
		),
		time_series_data AS (
			SELECT
				function_name,
				time_bucket,
				COUNT(*) AS total,
				COUNT(*) FILTER (WHERE outcome_type = 'FunctionReturn') AS success,
				COUNT(*) FILTER (WHERE outcome_type = 'FunctionError') AS error
			FROM target_function_calls
			GROUP BY function_name, time_bucket
		)
		SELECT
			function_name,
			SUM(total) AS total_invocations,
			SUM(success) AS total_success,
			SUM(error) AS total_error,
			ROUND(100.0 * SUM(success) / NULLIF(SUM(total), 0), 2) AS success_rate,
			jsonb_agg(
				jsonb_build_object(
					'time', time_bucket,
					'total', total,
					'success', success,
					'error', error,
					'success_rate', ROUND(100.0 * success / NULLIF(total, 0), 2)
				) ORDER BY time_bucket
			) AS time_series
		FROM time_series_data
		GROUP BY function_name
		ORDER BY total_invocations DESC`, bucketSize, fromClause, filterClause)

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query module function stats: %w", err)
	}

	stats, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[ModuleFunctionStats])
	if err != nil {
		return nil, fmt.Errorf("failed to collect module function stats: %w", err)
	}

	return stats, nil
}

// FunctionError represents a single unique error for a function
type FunctionError struct {
	ErrorMessage     string          `json:"error_message" db:"error_message"`
	FirstSeen        time.Time       `json:"first_seen" db:"first_seen"`
	LastSeen         time.Time       `json:"last_seen" db:"last_seen"`
	OccurrenceCount  int64           `json:"occurrence_count" db:"occurrence_count"`
	SampleWorkflowID string          `json:"sample_workflow_id" db:"sample_workflow_id"`
	TimeSeries       json.RawMessage `json:"time_series" db:"time_series" swaggertype:"object"`
}

// GetFunctionErrors returns detailed error statistics for a specific function
// over the specified time window, returning one row per unique error.
// Optional scriptName and workflowName filters narrow results to specific scripts/workflows.
func (s *ScriptStore) GetFunctionErrors(ctx context.Context, functionName string, timeWindow time.Duration, bucketSize, scriptName, workflowName string) ([]*FunctionError, error) {
	if bucketSize != "hour" && bucketSize != "day" {
		bucketSize = "hour"
	}

	// The runs join is always present for tenant filtering and for optional
	// script_name/workflow_name filters.
	args, filterClause := scriptIndexerRunFilterArgs(ctx, scriptName, workflowName)
	args["time_window"] = timeWindow
	args["function_name"] = functionName

	query := fmt.Sprintf(`
		WITH time_bounds AS (
			SELECT
				NOW() - @time_window::interval AS start_time,
				NOW() AS end_time
		),
		function_error_calls AS (
			-- Get FunctionCall events for this function that resulted in errors
			SELECT
				e.workflow_run_id,
				e.sequence_id,
				e.event_timestamp,
				r.workflow_id,
				date_trunc('%s', e.event_timestamp) AS time_bucket
			FROM script_workflow_events e
			CROSS JOIN time_bounds tb
			INNER JOIN script_workflow_events outcome
				ON outcome.workflow_run_id = e.workflow_run_id
				AND outcome.parent_sequence_id = e.sequence_id
				AND outcome.event_type = 'FunctionError'
			INNER JOIN script_workflow_runs r ON r.id = e.workflow_run_id
			WHERE e.event_type = 'FunctionCall'
			  AND e.function_name = @function_name
			  AND e.event_timestamp >= tb.start_time
			  AND e.event_timestamp <= tb.end_time%s
		),
		error_details AS (
			-- Get error details from the FunctionError events
			-- IMPORTANT: Error is nested in details.error, not top-level
			SELECT
				fec.workflow_id,
				fec.event_timestamp,
				fec.time_bucket,
				outcome.event_data->'details'->>'error' AS error_message
			FROM function_error_calls fec
			INNER JOIN script_workflow_events outcome
				ON outcome.workflow_run_id = fec.workflow_run_id
				AND outcome.parent_sequence_id = fec.sequence_id
				AND outcome.event_type = 'FunctionError'
		),
		error_time_series AS (
			-- Pre-aggregate time series per error message to avoid Cartesian product
			SELECT
				error_message,
				jsonb_agg(
					jsonb_build_object(
						'time', time_bucket,
						'count', count
					) ORDER BY time_bucket
				) AS time_series
			FROM (
				SELECT
					error_message,
					time_bucket,
					COUNT(*) AS count
				FROM error_details
				GROUP BY error_message, time_bucket
			) bucketed
			GROUP BY error_message
		)
		SELECT
			ed.error_message,
			MIN(ed.event_timestamp) AS first_seen,
			MAX(ed.event_timestamp) AS last_seen,
			COUNT(*) AS occurrence_count,
			(ARRAY_AGG(ed.workflow_id ORDER BY ed.event_timestamp DESC))[1] AS sample_workflow_id,
			ets.time_series
		FROM error_details ed
		LEFT JOIN error_time_series ets ON ets.error_message = ed.error_message
		GROUP BY ed.error_message, ets.time_series
		ORDER BY occurrence_count DESC`, bucketSize, filterClause)

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query function errors: %w", err)
	}

	errors, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[FunctionError])
	if err != nil {
		return nil, fmt.Errorf("failed to collect function errors: %w", err)
	}

	return errors, nil
}

// DeleteSkippedWorkflowRunsBatch deletes skip_indexing=TRUE runs older than cutoff.
// Events are deleted via CASCADE. Uses FOR UPDATE SKIP LOCKED to avoid contention.
func (s *ScriptStore) DeleteSkippedWorkflowRunsBatch(ctx context.Context, cutoffTime time.Time, batchSize int) (deleted int64, hasMore bool, err error) {
	query := `
		WITH to_delete AS (
			SELECT id FROM script_workflow_runs
			WHERE skip_indexing = TRUE
			  AND COALESCE(completed_at, created_at) < @cutoff_time
			ORDER BY id
			LIMIT @batch_size
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM script_workflow_runs
		WHERE id IN (SELECT id FROM to_delete)`

	args := pgx.NamedArgs{
		"cutoff_time": cutoffTime,
		"batch_size":  batchSize,
	}

	tag, err := s.pool.Exec(ctx, query, args)
	if err != nil {
		return 0, false, fmt.Errorf("failed to delete skipped workflow runs: %w", err)
	}

	deleted = tag.RowsAffected()
	hasMore = deleted == int64(batchSize)
	return deleted, hasMore, nil
}

// DeleteOldEventsBatch deletes events older than cutoff for non-skipped workflows.
// Preserves workflow run records. Uses FOR UPDATE SKIP LOCKED to avoid contention.
func (s *ScriptStore) DeleteOldEventsBatch(ctx context.Context, cutoffTime time.Time, batchSize int) (deleted int64, hasMore bool, err error) {
	query := `
		WITH to_delete AS (
			SELECT e.id FROM script_workflow_events e
			INNER JOIN script_workflow_runs r ON r.id = e.workflow_run_id
			WHERE r.skip_indexing = FALSE
			  AND e.created_at < @cutoff_time
			ORDER BY e.created_at
			LIMIT @batch_size
			FOR UPDATE OF e SKIP LOCKED
		)
		DELETE FROM script_workflow_events
		WHERE id IN (SELECT id FROM to_delete)`

	args := pgx.NamedArgs{
		"cutoff_time": cutoffTime,
		"batch_size":  batchSize,
	}

	tag, err := s.pool.Exec(ctx, query, args)
	if err != nil {
		return 0, false, fmt.Errorf("failed to delete old events: %w", err)
	}

	deleted = tag.RowsAffected()
	hasMore = deleted == int64(batchSize)
	return deleted, hasMore, nil
}

// BulkSkipIndexing sets skip_indexing=true for selected workflow runs.
// Returns how many rows were updated and how many workflow IDs were not found.
func (s *ScriptStore) BulkSkipIndexing(ctx context.Context, workflows []indexer.WorkflowIdentifier) (int, int, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	updatedCount := 0
	notFoundCount := 0

	validWorkflowIDs := make([]string, 0, len(workflows))
	validRunIDs := make([]string, 0, len(workflows))

	for _, wf := range workflows {
		workflowID := strings.TrimSpace(wf.WorkflowID)
		runID := strings.TrimSpace(wf.RunID)
		if workflowID == "" || runID == "" {
			notFoundCount++
			continue
		}
		validWorkflowIDs = append(validWorkflowIDs, workflowID)
		validRunIDs = append(validRunIDs, runID)
	}

	for start := 0; start < len(validWorkflowIDs); start += bulkSkipIndexingBatchSize {
		end := start + bulkSkipIndexingBatchSize
		if end > len(validWorkflowIDs) {
			end = len(validWorkflowIDs)
		}

		chunkWorkflowIDs := validWorkflowIDs[start:end]
		chunkRunIDs := validRunIDs[start:end]

		query := `
			UPDATE script_workflow_runs AS r
			SET skip_indexing = TRUE,
			    updated_at = NOW()
			FROM unnest(@workflow_ids::text[], @run_ids::text[]) AS i(workflow_id, run_id)
			WHERE r.workflow_id = i.workflow_id
			  AND r.run_id = i.run_id
			  AND r.tenant_uuid = @tenant_uuid`

		tag, err := s.pool.Exec(ctx, query, pgx.NamedArgs{
			"workflow_ids": chunkWorkflowIDs,
			"run_ids":      chunkRunIDs,
			"tenant_uuid":  tenantUUID,
		})
		if err != nil {
			return updatedCount, notFoundCount, fmt.Errorf("failed to update skip_indexing for batch: %w", err)
		}
		chunkUpdated := int(tag.RowsAffected())
		updatedCount += chunkUpdated
		notFoundCount += len(chunkWorkflowIDs) - chunkUpdated
	}

	return updatedCount, notFoundCount, nil
}
