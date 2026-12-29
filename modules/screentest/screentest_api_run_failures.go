// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/queryparam"
)

// runFailureResponse is one recorded failure within an orchestration. The
// analysis fields are nullable: regex and agent classifiers fill different ones.
type runFailureResponse struct {
	FailureID                 int64     `json:"failure_id"`
	SummaryID                 int64     `json:"summary_id"`
	ResultID                  int64     `json:"result_id"`
	ChildRunID                string    `json:"child_run_id"`
	TestName                  string    `json:"test_name"`
	TestStep                  *string   `json:"test_step" extensions:"x-nullable"`
	ErrorMessage              string    `json:"error_message"`
	NormalizedReason          *string   `json:"normalized_reason" extensions:"x-nullable"`
	FailureCategory           *string   `json:"failure_category" extensions:"x-nullable"`
	OperatorCategory          *string   `json:"operator_category" extensions:"x-nullable"`
	FailureSeverity           *string   `json:"failure_severity" extensions:"x-nullable"`
	LikelyRootCause           *string   `json:"likely_root_cause" extensions:"x-nullable"`
	ClassificationState       string    `json:"classification_state"`
	ClassifierSource          *string   `json:"classifier_source" extensions:"x-nullable"`
	ClassificationDescription *string   `json:"classification_description" extensions:"x-nullable"`
	Overridden                bool      `json:"overridden"`
	CreatedAt                 time.Time `json:"created_at"`
}

type runFailuresResponse = pageResponse[runFailureResponse]

// @Summary List failures for a screen test orchestration
// @Description Returns the failures recorded across one orchestration's runs, each with its classification state. classification_state is always present; pending means no classifier has processed the failure. The remaining analysis fields are nullable, since classifiers produce different evidence. When operator_category is set it supersedes failure_category, which is the precedence the report page applies; both are returned so a caller can see the original classifier output. overridden is the flag on the failure's parent result, matching /test-results; the same key on /summaries is the run-level flag and the two can disagree. A dismissed failure is still listed here, and its result may report PASSED on /test-results. Rows are ordered oldest run first, and unlike /summaries this endpoint also lists failures from an orchestration that is still running.
// @Tags screen-test
// @Produce json
// @Param workflowID path string true "Orchestration workflow ID"
// @Param page query int false "1-based page number" default(1)
// @Param page_size query int false "Failures per page (1-200)" default(100)
// @Success 200 {object} runFailuresResponse
// @Failure 400 {string} string "Bad Request"
// @Failure 404 {string} string "Not Found"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/screen-test/runs/{workflowID}/failures [get]
func (m *Module) apiRunFailures(w http.ResponseWriter, r *http.Request) {
	page, err := m.RunFailures(r.Context(), r.PathValue("workflowID"), r.URL.Query())
	if err != nil {
		httpresponse.WriteError(w, r, m.logger, err)
		return
	}
	m.writeJSON(w, r, page)
}

// RunFailuresPage is one page of the failures of an orchestration.
type RunFailuresPage = runFailuresResponse

// RunFailures returns one page of the failures of one orchestration. The query
// parameters and errors are those of
// GET /api/v1/screen-test/runs/{workflowID}/failures.
func (m *Module) RunFailures(ctx context.Context, workflowID string, query url.Values) (RunFailuresPage, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return RunFailuresPage{}, badRequest(errors.New("workflowID path segment is required"))
	}

	if err := validateQueryParams(query, "page", "page_size"); err != nil {
		return RunFailuresPage{}, badRequest(err)
	}

	page, err := queryparam.PositiveInt(query, "page", 1, results.MaxPage)
	if err != nil {
		return RunFailuresPage{}, badRequest(err)
	}

	pageSize, err := queryparam.PositiveInt(query, "page_size", apiScreenTestDefaultPageSize, results.MaxPageSize)
	if err != nil {
		return RunFailuresPage{}, badRequest(err)
	}

	if err = m.checkOrchestrationExists(ctx, workflowID); err != nil {
		return RunFailuresPage{}, err
	}

	result, err := m.resultsStore.GetFailuresForWorkflow(ctx, workflowID, page, pageSize)
	if err != nil {
		m.logger.Error("failed to query screen test failures", "error", err, "workflow_id", workflowID)
		return RunFailuresPage{}, internalError("failed to query screen test failures")
	}

	rows := make([]runFailureResponse, 0, len(result.Rows))
	for _, f := range result.Rows {
		rows = append(rows, runFailureResponse{
			FailureID:                 f.FailureID,
			SummaryID:                 f.SummaryID,
			ResultID:                  f.ResultID,
			ChildRunID:                f.ChildRunID,
			TestName:                  f.TestName,
			TestStep:                  f.TestStep,
			ErrorMessage:              f.ErrorMessage,
			NormalizedReason:          f.NormalizedReason,
			FailureCategory:           f.FailureCategory,
			OperatorCategory:          f.OperatorCategory,
			FailureSeverity:           f.FailureSeverity,
			LikelyRootCause:           f.LikelyRootCause,
			ClassificationState:       f.ClassificationState,
			ClassifierSource:          f.ClassifierSource,
			ClassificationDescription: f.ClassificationDescription,
			Overridden:                f.Overridden,
			CreatedAt:                 f.CreatedAt,
		})
	}

	return RunFailuresPage{
		Data:       rows,
		TotalCount: result.TotalCount,
		Page:       page,
		PageSize:   pageSize,
		HasMore:    hasMorePages(page, pageSize, len(rows), result.TotalCount, results.MaxPage),
	}, nil
}
