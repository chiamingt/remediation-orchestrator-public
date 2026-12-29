// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/queryparam"
)

// runResponse is one screen test orchestration run.
type runResponse struct {
	WorkflowID      string                  `json:"workflow_id"`
	RunID           string                  `json:"run_id"`
	ScriptName      string                  `json:"script_name"`
	EntrypointName  string                  `json:"entrypoint_name"`
	Status          string                  `json:"status"`
	RequestedBy     string                  `json:"requested_by"`
	Tags            []string                `json:"tags"`
	CreatedAt       time.Time               `json:"created_at"`
	StartedAt       *time.Time              `json:"started_at"`
	CompletedAt     *time.Time              `json:"completed_at"`
	PhaseCount      *int                    `json:"phase_count"`
	NodeCount       *int                    `json:"node_count"`
	PassedNodeCount *int                    `json:"passed_node_count"`
	FailedNodeCount *int                    `json:"failed_node_count"`
	GroupCounts     *runGroupCountsResponse `json:"group_counts" extensions:"x-nullable"`
}

// runGroupCountsResponse counts a run's node group rows, one per group per
// phase. Failed and Canceled are disjoint: the cancel path records an error
// too, so counting cancels as failures would misreport a canceled run.
// FirstError is truncated; the node-groups endpoint carries the full text.
type runGroupCountsResponse struct {
	Total      int    `json:"total"`
	Failed     int    `json:"failed"`
	Canceled   int    `json:"canceled"`
	FirstError string `json:"first_error,omitempty"`
}

type runsResponse = pageResponse[runResponse]

// @Summary List screen test orchestration runs
// @Description Returns screen test orchestration runs, newest first by default. This is how a caller discovers workflow_id values to pass to the run-scoped endpoints.
// @Tags screen-test
// @Produce json
// @Param script_name query string false "Comma-separated script names"
// @Param entrypoint_name query string false "Comma-separated entrypoint names"
// @Param requested_by query string false "Comma-separated requesters"
// @Param tags query string false "Comma-separated tags, matching runs which carry any of the provided tags"
// @Param workflow_id query string false "Comma-separated orchestration workflow IDs"
// @Param run_id query string false "Exact run ID of the orchestration itself, not the child run that /test-results reports as child_run_id"
// @Param sort_dir query string false "created_at sort direction" Enums(asc, desc) default(desc)
// @Param page query int false "1-based page number" default(1)
// @Param page_size query int false "Rows per page (1-250)" default(100)
// @Success 200 {object} runsResponse
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/screen-test/runs [get]
func (m *Module) apiRuns(w http.ResponseWriter, r *http.Request) {
	page, err := m.Runs(r.Context(), r.URL.Query())
	if err != nil {
		httpresponse.WriteError(w, r, m.logger, err)
		return
	}
	m.writeJSON(w, r, page)
}

// RunsPage is one page of screen test orchestration runs.
type RunsPage = runsResponse

// Runs returns one page of orchestration runs. The query parameters and errors
// are those of GET /api/v1/screen-test/runs.
func (m *Module) Runs(ctx context.Context, query url.Values) (RunsPage, error) {
	if err := validateQueryParams(query,
		"script_name", "entrypoint_name", "requested_by", "tags", "workflow_id",
		"run_id", "sort_dir", "page", "page_size",
	); err != nil {
		return RunsPage{}, badRequest(err)
	}

	page, err := queryparam.PositiveInt(query, "page", 1, orchRunsMaxPage)
	if err != nil {
		return RunsPage{}, badRequest(err)
	}

	pageSize, err := queryparam.PositiveInt(query, "page_size", apiScreenTestDefaultPageSize, orchRunsMaxPageSize)
	if err != nil {
		return RunsPage{}, badRequest(err)
	}

	sortDir, err := parseSortDirParam(query)
	if err != nil {
		return RunsPage{}, badRequest(err)
	}

	scriptNames, err := queryparam.CSV(query, "script_name")
	if err != nil {
		return RunsPage{}, badRequest(err)
	}
	entrypointNames, err := queryparam.CSV(query, "entrypoint_name")
	if err != nil {
		return RunsPage{}, badRequest(err)
	}
	requestedBy, err := queryparam.CSV(query, "requested_by")
	if err != nil {
		return RunsPage{}, badRequest(err)
	}
	tags, err := queryparam.CSV(query, "tags")
	if err != nil {
		return RunsPage{}, badRequest(err)
	}
	workflowIDs, err := queryparam.CSV(query, "workflow_id")
	if err != nil {
		return RunsPage{}, badRequest(err)
	}

	result, err := GetScreenTestOrchestrationRuns(ctx, m.pool, GetScreenTestOrchestrationRunsArgs{
		RunID:             strings.TrimSpace(query.Get("run_id")),
		WorkflowID:        workflowIDs,
		ScriptName:        scriptNames,
		EntrypointName:    entrypointNames,
		RequestedBy:       requestedBy,
		Tags:              tags,
		Page:              page,
		PageSize:          pageSize,
		CreatedAtSortDir:  sortDir,
		IncludeGroupStats: true,
	})
	if err != nil {
		m.logger.Error("failed to query screen test runs", "error", err)
		return RunsPage{}, internalError("failed to query screen test runs")
	}

	rows := make([]runResponse, 0, len(result.ScreenTestRuns))
	for _, run := range result.ScreenTestRuns {
		row := runResponse{
			WorkflowID:      run.WorkflowID,
			RunID:           run.RunID,
			ScriptName:      run.ScriptName,
			EntrypointName:  run.EntrypointName,
			Status:          string(run.Status),
			RequestedBy:     run.RequestedBy,
			Tags:            run.Tags,
			CreatedAt:       run.CreatedAt,
			StartedAt:       run.StartedAt,
			CompletedAt:     run.CompletedAt,
			PhaseCount:      run.PhaseCount,
			NodeCount:       run.NodeCount,
			PassedNodeCount: run.PassedNodeCount,
			FailedNodeCount: run.FailedNodeCount,
		}
		if gs, ok := result.GroupStats[run.RunID]; ok {
			row.GroupCounts = &runGroupCountsResponse{
				Total:      gs.Total,
				Failed:     gs.Failed,
				Canceled:   gs.Canceled,
				FirstError: gs.FirstError,
			}
		}
		rows = append(rows, row)
	}

	return RunsPage{
		Data:       rows,
		TotalCount: result.TotalResults,
		Page:       result.Page,
		PageSize:   result.PageSize,
		HasMore:    hasMorePages(result.Page, result.PageSize, len(rows), result.TotalResults, orchRunsMaxPage),
	}, nil
}
