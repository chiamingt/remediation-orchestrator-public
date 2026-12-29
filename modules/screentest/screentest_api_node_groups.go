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

// validatorResultResponse is the verdict a phase's validator returned for one
// node group. Decoding rather than forwarding the raw JSON loses nothing: the
// phase runner already decodes into this same shape before persisting it.
type validatorResultResponse struct {
	Result         bool              `json:"result"`
	FailureReason  string            `json:"failure_reason"`
	FailedTest     string            `json:"failed_test"`
	ReproCmd       string            `json:"repro_cmd"`
	LogPath        string            `json:"log_path"`
	KnownBadNodes  map[string]string `json:"known_bad_nodes"`
	SkippedNodes   map[string]string `json:"skipped_nodes"`
	NonFatalErrors []string          `json:"non_fatal_errors"`
}

// nodeGroupResponse is one node group of one phase of an orchestration.
type nodeGroupResponse struct {
	ScreenTestRunID string                   `json:"screentest_run_id"`
	PhaseNumber     int                      `json:"phase_number"`
	PhaseName       string                   `json:"phase_name"`
	GroupID         string                   `json:"group_id"`
	GroupType       string                   `json:"group_type"`
	NodeHostnames   []string                 `json:"node_hostnames"`
	ChildWorkflowID string                   `json:"child_workflow_id"`
	ChildRunID      string                   `json:"child_run_id"`
	Status          string                   `json:"status"`
	TestStatus      *string                  `json:"test_status" extensions:"x-nullable"`
	Outcome         string                   `json:"outcome"`
	Error           *string                  `json:"error" extensions:"x-nullable"`
	ValidatorResult *validatorResultResponse `json:"validator_result" extensions:"x-nullable"`
	StartedAt       *time.Time               `json:"started_at" extensions:"x-nullable"`
	CompletedAt     *time.Time               `json:"completed_at" extensions:"x-nullable"`
}

type nodeGroupsResponse = pageResponse[nodeGroupResponse]

// @Summary List node groups for a screen test orchestration
// @Description Returns the per-node-group rows of one orchestration, oldest phase first and oldest group first within a phase. When a validator fails during setup, its reason is recorded on the node group and never reaches the results tables, so /summaries, /failures and /test-results all return zero rows for the same workflow while the groups here carry error and validator_result.failed_test. /runs reports the same class of failure, but only as group_counts.first_error: one error per run, truncated to 200 characters. This endpoint carries the full text and the per-group detail. Read outcome rather than status: status is what the phase runner last recorded for the child workflow, not a value read back from Temporal, so it reports COMPLETED for a group whose validator failed. error is set on every failure the phase runner observes and checkpoints; a group left at outcome queuing or running with a null error was abandoned, its phase killed before it could record one. validator_result is null when the group failed before a validator produced one, such as a child workflow that errored or was canceled. Rows are returned for every attempt of the workflow; partition by screentest_run_id to separate them. child_workflow_id and child_run_id together address the group's execution for /api/v1/script/debug, and both are required, since the child workflow ID carries no orchestration discriminator and repeats across re-runs of the same script over the same nodes.
// @Tags screen-test
// @Produce json
// @Param workflowID path string true "Orchestration workflow ID"
// @Param phase_number query int false "Restrict to a single phase"
// @Param page query int false "1-based page number" default(1)
// @Param page_size query int false "Rows per page (1-200)" default(100)
// @Success 200 {object} nodeGroupsResponse
// @Failure 400 {string} string "Bad Request"
// @Failure 404 {string} string "Not Found"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/screen-test/runs/{workflowID}/node-groups [get]
func (m *Module) apiRunNodeGroups(w http.ResponseWriter, r *http.Request) {
	page, err := m.RunNodeGroups(r.Context(), r.PathValue("workflowID"), r.URL.Query())
	if err != nil {
		httpresponse.WriteError(w, r, m.logger, err)
		return
	}
	m.writeJSON(w, r, page)
}

// RunNodeGroupsPage is one page of the node groups of an orchestration.
type RunNodeGroupsPage = nodeGroupsResponse

// RunNodeGroups returns one page of the node groups of one orchestration. The
// query parameters and errors are those of
// GET /api/v1/screen-test/runs/{workflowID}/node-groups.
func (m *Module) RunNodeGroups(ctx context.Context, workflowID string, query url.Values) (RunNodeGroupsPage, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return RunNodeGroupsPage{}, badRequest(errors.New("workflowID path segment is required"))
	}

	if err := validateQueryParams(query, "page", "page_size", "phase_number"); err != nil {
		return RunNodeGroupsPage{}, badRequest(err)
	}

	page, err := queryparam.PositiveInt(query, "page", 1, results.MaxPage)
	if err != nil {
		return RunNodeGroupsPage{}, badRequest(err)
	}

	pageSize, err := queryparam.PositiveInt(query, "page_size", apiScreenTestDefaultPageSize, results.MaxPageSize)
	if err != nil {
		return RunNodeGroupsPage{}, badRequest(err)
	}

	var phaseNumber *int
	if query.Has("phase_number") {
		n, phaseErr := queryparam.PositiveInt(query, "phase_number", 1, maxPhaseNumber)
		if phaseErr != nil {
			return RunNodeGroupsPage{}, badRequest(phaseErr)
		}
		phaseNumber = &n
	}

	if err = m.checkOrchestrationExists(ctx, workflowID); err != nil {
		return RunNodeGroupsPage{}, err
	}

	result, err := GetNodeGroupRunsByWorkflowID(ctx, m.pool, GetNodeGroupRunsByWorkflowIDArgs{
		WorkflowID:  workflowID,
		PhaseNumber: phaseNumber,
		Page:        page,
		PageSize:    pageSize,
	})
	if err != nil {
		m.logger.Error("failed to query screen test node groups", "error", err, "workflow_id", workflowID)
		return RunNodeGroupsPage{}, internalError("failed to query screen test node groups")
	}

	rows := make([]nodeGroupResponse, 0, len(result.NodeGroupRuns))
	for _, ngr := range result.NodeGroupRuns {
		row := nodeGroupResponse{
			ScreenTestRunID: ngr.ScreenTestRunID,
			PhaseNumber:     ngr.PhaseNumber,
			PhaseName:       ngr.PhaseName,
			GroupID:         ngr.GroupID,
			GroupType:       ngr.GroupType,
			NodeHostnames:   ngr.NodeHostnames,
			ChildWorkflowID: ngr.WorkflowID,
			ChildRunID:      ngr.RunID,
			Status:          string(ngr.Status),
			Outcome:         nodeGroupRunStatus(ngr.NodeGroupRun),
			Error:           ngr.Error,
			StartedAt:       ngr.StartedAt,
			CompletedAt:     ngr.CompletedAt,
		}
		if ngr.NodeHostnames == nil {
			row.NodeHostnames = []string{}
		}
		if ngr.TestStatus != nil {
			ts := string(*ngr.TestStatus)
			row.TestStatus = &ts
		}
		// A validator result that will not decode must not cost the caller the
		// rest of the page; error already carries the reason in plain text.
		if len(ngr.ValidatorResult) > 0 {
			var vr validatorResultResponse
			if jsonErr := json.Unmarshal(ngr.ValidatorResult, &vr); jsonErr != nil {
				m.logger.Warn("failed to unmarshal validator result",
					"error", jsonErr, "workflow_id", workflowID, "group_id", ngr.GroupID)
			} else {
				row.ValidatorResult = &vr
			}
		}
		rows = append(rows, row)
	}

	return RunNodeGroupsPage{
		Data:       rows,
		TotalCount: result.TotalResults,
		Page:       result.Page,
		PageSize:   result.PageSize,
		HasMore:    hasMorePages(result.Page, result.PageSize, len(rows), result.TotalResults, results.MaxPage),
	}, nil
}
