// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/queryparam"
)

// runSummaryResponse is one per-run summary of an orchestration. ResultPath is
// omitted deliberately: it is an internal object-store location.
type runSummaryResponse struct {
	SummaryID     int64           `json:"summary_id"`
	ChildRunID    string          `json:"child_run_id"`
	TestType      string          `json:"test_type"`
	SchemaVersion string          `json:"schema_version"`
	OverallPassed bool            `json:"overall_passed"`
	Overridden    bool            `json:"overridden"`
	TotalTests    int             `json:"total_tests"`
	PassedTests   int             `json:"passed_tests"`
	FailedTests   int             `json:"failed_tests"`
	SkippedTests  int             `json:"skipped_tests"`
	TestTimestamp time.Time       `json:"test_timestamp"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
	Extensions    json.RawMessage `json:"extensions" swaggertype:"object" extensions:"x-nullable"`
}

type runSummariesResponse = pageResponse[runSummaryResponse]

// @Summary List summaries for a screen test orchestration
// @Description Returns the per-run summaries belonging to one orchestration workflow, including each run's opaque extensions payload. child_run_id identifies the child/group Temporal execution that produced the summary, not the orchestration run ID returned by /runs. Extensions is null for 1.0.x results, which have no extensions concept. Rows are ordered oldest run first; the order is fixed and not caller-selectable.
// @Tags screen-test
// @Produce json
// @Param workflowID path string true "Orchestration workflow ID"
// @Param page query int false "1-based page number" default(1)
// @Param page_size query int false "Rows per page (1-200)" default(100)
// @Success 200 {object} runSummariesResponse
// @Failure 400 {string} string "Bad Request"
// @Failure 404 {string} string "Not Found"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/screen-test/runs/{workflowID}/summaries [get]
func (m *Module) apiRunSummaries(w http.ResponseWriter, r *http.Request) {
	page, err := m.RunSummaries(r.Context(), r.PathValue("workflowID"), r.URL.Query())
	if err != nil {
		httpresponse.WriteError(w, r, m.logger, err)
		return
	}
	m.writeJSON(w, r, page)
}

// RunSummariesPage is one page of the per-run summaries of an orchestration.
type RunSummariesPage = runSummariesResponse

// RunSummaries returns one page of the summaries of one orchestration. The
// query parameters and errors are those of
// GET /api/v1/screen-test/runs/{workflowID}/summaries.
func (m *Module) RunSummaries(ctx context.Context, workflowID string, query url.Values) (RunSummariesPage, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return RunSummariesPage{}, badRequest(errors.New("workflowID path segment is required"))
	}

	if err := validateQueryParams(query, "page", "page_size"); err != nil {
		return RunSummariesPage{}, badRequest(err)
	}

	page, err := queryparam.PositiveInt(query, "page", 1, results.MaxPage)
	if err != nil {
		return RunSummariesPage{}, badRequest(err)
	}

	pageSize, err := queryparam.PositiveInt(query, "page_size", apiScreenTestDefaultPageSize, results.MaxPageSize)
	if err != nil {
		return RunSummariesPage{}, badRequest(err)
	}

	if err = m.checkOrchestrationExists(ctx, workflowID); err != nil {
		return RunSummariesPage{}, err
	}

	summaries, totalCount, err := m.resultsStore.GetSummariesForWorkflow(ctx, workflowID, page, pageSize)
	if err != nil {
		m.logger.Error("failed to query screen test run summaries", "error", err, "workflow_id", workflowID)
		return RunSummariesPage{}, internalError("failed to query screen test run summaries")
	}

	rows := make([]runSummaryResponse, 0, len(summaries))
	for _, s := range summaries {
		rows = append(rows, runSummaryResponse{
			SummaryID:     s.ID,
			ChildRunID:    s.RunID,
			TestType:      s.TestType,
			SchemaVersion: s.SchemaVersion,
			OverallPassed: s.OverallPassed,
			Overridden:    s.Overridden,
			TotalTests:    s.TotalTests,
			PassedTests:   s.PassedTests,
			FailedTests:   s.FailedTests,
			SkippedTests:  s.SkippedTests,
			TestTimestamp: s.TestTimestamp,
			CreatedAt:     s.CreatedAt,
			UpdatedAt:     s.UpdatedAt,
			Extensions:    s.Extensions,
		})
	}

	return RunSummariesPage{
		Data:       rows,
		TotalCount: totalCount,
		Page:       page,
		PageSize:   pageSize,
		HasMore:    hasMorePages(page, pageSize, len(rows), totalCount, results.MaxPage),
	}, nil
}
