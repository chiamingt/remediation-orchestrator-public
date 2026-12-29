// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/queryparam"
)

// apiTestResultsSortColumns lists the sort keys this endpoint accepts.
var apiTestResultsSortColumns = map[string]bool{
	results.ColTestTimestamp: true,
	results.ColHostname:      true,
	results.ColTestName:      true,
	results.ColPhaseName:     true,
	results.ColHostStatus:    true,
	results.ColResultStatus:  true,
	results.ColChildRunID:    true,
}

// testResultResponse is one row of GET /api/v1/screen-test/test-results.
type testResultResponse struct {
	ResultID         int64     `json:"result_id"`
	ChildRunID       string    `json:"child_run_id"`
	WorkflowID       *string   `json:"workflow_id"`
	DatacenterNodeID *string   `json:"datacenter_node_id"`
	Hostname         string    `json:"hostname"`
	PhaseName        string    `json:"phase_name"`
	TestType         string    `json:"test_type"`
	TestName         string    `json:"test_name"`
	TestStep         *string   `json:"test_step"`
	HostStatus       string    `json:"host_status"`
	ResultStatus     string    `json:"result_status"`
	Overridden       bool      `json:"overridden"`
	Tags             []string  `json:"tags"`
	TestTimestamp    time.Time `json:"test_timestamp"`
}

type testResultsResponse = pageResponse[testResultResponse]

// @Summary List screen test results
// @Description Returns individual screen test results with filtering, sorting and pagination. Each row carries its result_id and parent workflow_id, and total_count reports the unpaginated match count.
// @Tags screen-test
// @Produce json
// @Param host_status query []string false "Comma-separated per-host statuses, e.g. FAILED,ERRORED. Matches the row's host_status, not its result_status; results recorded before per-host status existed report UNKNOWN." collectionFormat(csv) Enums(PASSED, FAILED, SKIPPED, ERRORED, UNKNOWN, CANCELLED)
// @Param datacenter_node_id query string false "Exact datacenter node ID (serial number). The identifier to query a node by; hostnames are reused across hardware."
// @Param workflow_id query string false "Exact parent orchestration workflow ID, as reported in each row's workflow_id. This is how results are scoped to one orchestration."
// @Param child_run_id query string false "Exact Temporal run ID of the group child workflow that produced the result, as reported in each row's child_run_id. This is the child workflow's own run, not the orchestration's; to scope results to one orchestration use workflow_id."
// @Param tags query string false "Comma-separated tags; a row matches if it carries any of them"
// @Param from query string false "Lower bound on test_timestamp, RFC3339"
// @Param to query string false "Upper bound on test_timestamp, RFC3339"
// @Param sort query string false "Sort column" Enums(test_timestamp, hostname, test_name, phase_name, host_status, result_status, child_run_id) default(test_timestamp)
// @Param sort_dir query string false "Sort direction" Enums(asc, desc) default(desc)
// @Param page query int false "1-based page number" default(1)
// @Param page_size query int false "Rows per page (1-200)" default(100)
// @Success 200 {object} testResultsResponse
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/screen-test/test-results [get]
func (m *Module) apiTestResults(w http.ResponseWriter, r *http.Request) {
	page, err := m.TestResults(r.Context(), r.URL.Query())
	if err != nil {
		httpresponse.WriteError(w, r, m.logger, err)
		return
	}
	m.writeJSON(w, r, page)
}

// TestResultsPage is one page of individual screen test results.
type TestResultsPage = testResultsResponse

// TestResults returns one page of test results. The query parameters and
// errors are those of GET /api/v1/screen-test/test-results.
func (m *Module) TestResults(ctx context.Context, query url.Values) (TestResultsPage, error) {
	if err := validateQueryParams(query,
		"host_status", "datacenter_node_id", "workflow_id", "child_run_id", "tags",
		"from", "to", "sort", "sort_dir", "page", "page_size",
	); err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	page, err := queryparam.PositiveInt(query, "page", 1, results.MaxPage)
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	pageSize, err := queryparam.PositiveInt(query, "page_size", apiScreenTestDefaultPageSize, results.MaxPageSize)
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	fromTime, err := parseOptionalTimeParam(query, "from")
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	toTime, err := parseOptionalTimeParam(query, "to")
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}
	if !fromTime.IsZero() && !toTime.IsZero() && fromTime.After(toTime) {
		return TestResultsPage{}, badRequest(errors.New("invalid time range: from must not be after to"))
	}

	sortColumn := results.ColTestTimestamp
	if v := strings.TrimSpace(query.Get("sort")); v != "" {
		if !apiTestResultsSortColumns[v] {
			return TestResultsPage{}, badRequest(fmt.Errorf("invalid sort: %q is not a sortable column", v))
		}
		sortColumn = v
	}

	sortDir, err := parseSortDirParam(query)
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	hostStatuses, err := queryparam.CSV(query, "host_status")
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}
	if err = results.ValidateStatuses(hostStatuses); err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	tags, err := queryparam.CSV(query, "tags")
	if err != nil {
		return TestResultsPage{}, badRequest(err)
	}

	result, err := m.resultsStore.GetTestResults(ctx, results.GetTestResultsOptions{
		StatusFilter:           strings.Join(hostStatuses, ","),
		DatacenterNodeIDFilter: strings.TrimSpace(query.Get("datacenter_node_id")),
		WorkflowIDFilter:       strings.TrimSpace(query.Get("workflow_id")),
		ChildRunIDFilter:       strings.TrimSpace(query.Get("child_run_id")),
		TagsFilter:             tags,
		FromTime:               fromTime,
		ToTime:                 toTime,
		SortColumn:             sortColumn,
		SortDir:                sortDir,
		Page:                   page,
		PageSize:               pageSize,
	})
	if err != nil {
		m.logger.Error("failed to query screen test results", "error", err)
		return TestResultsPage{}, internalError("failed to query screen test results")
	}

	rows := make([]testResultResponse, 0, len(result.Rows))
	for _, row := range result.Rows {
		rows = append(rows, testResultResponse{
			ResultID:         row.ResultID,
			ChildRunID:       row.ChildRunID,
			WorkflowID:       row.WorkflowID,
			DatacenterNodeID: row.DatacenterNodeID,
			Hostname:         row.Hostname,
			PhaseName:        row.PhaseName,
			TestType:         row.TestType,
			TestName:         row.TestName,
			TestStep:         row.TestStep,
			HostStatus:       row.HostStatus,
			ResultStatus:     row.ResultStatus,
			Overridden:       row.Overridden,
			Tags:             row.Tags,
			TestTimestamp:    row.TestTimestamp,
		})
	}

	return TestResultsPage{
		Data:       rows,
		TotalCount: result.TotalCount,
		Page:       page,
		PageSize:   pageSize,
		HasMore:    hasMorePages(page, pageSize, len(rows), result.TotalCount, results.MaxPage),
	}, nil
}
