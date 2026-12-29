// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
)

type validationReader interface {
	Runs(ctx context.Context, query url.Values) (screentest.RunsPage, error)
	TestResults(ctx context.Context, query url.Values) (screentest.TestResultsPage, error)
	RunSummaries(ctx context.Context, workflowID string, query url.Values) (screentest.RunSummariesPage, error)
	RunFailures(ctx context.Context, workflowID string, query url.Values) (screentest.RunFailuresPage, error)
	RunNodeGroups(ctx context.Context, workflowID string, query url.Values) (screentest.RunNodeGroupsPage, error)
	NodeGroupRun(ctx context.Context, runID string) (screentest.NodeGroupRunIDs, error)
	MetricsCatalog(ctx context.Context) (screentest.TestMetricCatalog, error)
	MetricsData(ctx context.Context, query url.Values) (*results.MetricTrendResult, error)
	RunArtifacts(ctx context.Context, workflowID string, query url.Values) (screentest.RunArtifactsPage, error)
	ArtifactDownloadURL(ctx context.Context, artifactID int64) (screentest.ArtifactDownloadLink, error)
}

const validationPagingHint = " When has_more is true, increase page by 1 to get the next page."

const validationEmptyResultHint = " An empty result does not show that the orchestration was healthy. Examine the node groups of the orchestration."

var validationRunsTool = &mcp.Tool{
	Name: "validation_runs",
	Description: "Get the validation orchestration runs, newest first. Use the workflow_id of a run to get its test results, summaries, failures and node groups. " +
		"status is the last status that Remediation Orchestrator recorded for the orchestration. It is not a result of the node tests. " +
		"When no test ran, a run can have status COMPLETED with passed_node_count and failed_node_count 0. Thus the node counts are not a reliable health signal. " +
		"Use group_counts. It counts the node group rows, one row for each group in each phase. failed and canceled do not overlap. " +
		"When failed is more than 0, get the node groups of the run to see the full errors." + validationPagingHint,
}

var validationTestResultsTool = &mcp.Tool{
	Name: "validation_test_results",
	Description: "Get individual validation test results. Each row has its result_id, the child_run_id of the group workflow that made it and the workflow_id of its orchestration. " +
		"workflow_id is null when it is not known. To get the results of one node, use datacenter_node_id, because a hostname can move to replacement hardware. " +
		"A row exists only for a test that ran. If an orchestration failed before a test ran, the result is empty." + validationEmptyResultHint + validationPagingHint,
}

var validationRunSummariesTool = &mcp.Tool{
	Name: "validation_run_summaries",
	Description: "Get the summaries of one orchestration, one for each child run, oldest run first. child_run_id is the run of the group child workflow, not the run of the orchestration. " +
		"extensions is null for results of schema version 1.0.x. A summary exists only after a test made a result. If the orchestration failed during setup, the result is empty." +
		validationEmptyResultHint + validationPagingHint,
}

var validationRunFailuresTool = &mcp.Tool{
	Name: "validation_run_failures",
	Description: "Get the failures of one orchestration with their classification, oldest run first. classification_state is always set. The value pending means that no classifier examined the failure. " +
		"The other analysis fields can be null, because each classifier gives different data. When operator_category is set, it replaces failure_category. " +
		"overridden is the flag of the parent test result, not the flag of the run summary. The two flags can be different. " +
		"A dismissed failure stays in the list, and its test result can show PASSED. The failures of an orchestration that is still running are also in the list. " +
		"A failure exists only for a test that ran. If the orchestration failed before a test ran, the result is empty." + validationEmptyResultHint + validationPagingHint,
}

var validationNodeGroupsTool = &mcp.Tool{
	Name: "validation_node_groups",
	Description: "Get the node groups of one orchestration, oldest phase first. If a validator fails during setup, its node group has error and validator_result.failed_test. " +
		"That group has no test results, summaries or failures. The other groups of the orchestration can still have them. The runs show only the first error of a run, cut to 200 characters. " +
		"Use outcome, not status. outcome is passed, failed, queuing, running, canceled, terminated or timed_out. " +
		"status is the last status that the phase runner recorded. It is COMPLETED also when the validator failed. " +
		"error is set for each failure that the phase runner recorded. If outcome is queuing or running, the group can still be active, or the phase stopped before the group finished. " +
		"Before you report that a phase stopped, examine the status of the orchestration run. " +
		"validator_result is null when the group failed before the validator gave a result. " +
		"The rows include all attempts of the orchestration. Use screentest_run_id to separate the attempts. " +
		"Use child_workflow_id and child_run_id together to get the timeline of one group." + validationPagingHint,
}

var validationNodeGroupRunTool = &mcp.Tool{
	Name: "validation_node_group_run",
	Description: "Get the workflow_id of one node group run from its run_id. The run_id is the child_run_id of a test result or a run summary. " +
		"Use the workflow_id and run_id together to get the timeline of the run.",
}

type ValidationRunsParams struct {
	ScriptName     []string `json:"script_name,omitempty" jsonschema:"Script names to include, for example screen_test_v2.star."`
	EntrypointName []string `json:"entrypoint_name,omitempty" jsonschema:"Entrypoint names to include."`
	RequestedBy    []string `json:"requested_by,omitempty" jsonschema:"Requesters to include."`
	Tags           []string `json:"tags,omitempty" jsonschema:"Tags. A run matches when it has one or more of these tags."`
	WorkflowID     []string `json:"workflow_id,omitempty" jsonschema:"Orchestration workflow IDs to include."`
	RunID          string   `json:"run_id,omitempty" jsonschema:"Run ID of the orchestration. This is not the child_run_id of a test result."`
	SortDir        string   `json:"sort_dir,omitempty" jsonschema:"Sort direction of created_at: asc or desc. Default desc."`
	Page           *int     `json:"page,omitempty" jsonschema:"Page number, from 1 to 10000. Default 1."`
	PageSize       *int     `json:"page_size,omitempty" jsonschema:"Number of runs on one page, from 1 to 250. Default 100."`
}

type ValidationTestResultsParams struct {
	HostStatus       []string `json:"host_status,omitempty" jsonschema:"Host statuses to include: PASSED, FAILED, SKIPPED, ERRORED, UNKNOWN or CANCELLED. The filter uses host_status, not result_status. Results from before host statuses existed have UNKNOWN."`
	DatacenterNodeID string   `json:"datacenter_node_id,omitempty" jsonschema:"Datacenter node ID (serial number) of one node."`
	WorkflowID       string   `json:"workflow_id,omitempty" jsonschema:"Workflow ID of one orchestration."`
	ChildRunID       string   `json:"child_run_id,omitempty" jsonschema:"Run ID of the group child workflow that made the result. This is not the run of the orchestration."`
	Tags             []string `json:"tags,omitempty" jsonschema:"Tags. A result matches when it has one or more of these tags."`
	From             string   `json:"from,omitempty" jsonschema:"Earliest test_timestamp, in RFC 3339 format with a time zone, for example 2026-08-18T00:00:00Z."`
	To               string   `json:"to,omitempty" jsonschema:"Latest test_timestamp, in RFC 3339 format with a time zone, for example 2026-08-18T23:59:59Z."`
	Sort             string   `json:"sort,omitempty" jsonschema:"Sort column: test_timestamp, hostname, test_name, phase_name, host_status, result_status or child_run_id. Default test_timestamp."`
	SortDir          string   `json:"sort_dir,omitempty" jsonschema:"Sort direction: asc or desc. Default desc."`
	Page             *int     `json:"page,omitempty" jsonschema:"Page number, from 1 to 10000. Default 1."`
	PageSize         *int     `json:"page_size,omitempty" jsonschema:"Number of results on one page, from 1 to 200. Default 100."`
}

type ValidationRunPageParams struct {
	WorkflowID string `json:"workflow_id" jsonschema:"Orchestration workflow ID. Required."`
	Page       *int   `json:"page,omitempty" jsonschema:"Page number, from 1 to 10000. Default 1."`
	PageSize   *int   `json:"page_size,omitempty" jsonschema:"Number of rows on one page, from 1 to 200. Default 100."`
}

type ValidationNodeGroupsParams struct {
	WorkflowID  string `json:"workflow_id" jsonschema:"Orchestration workflow ID. Required."`
	PhaseNumber *int   `json:"phase_number,omitempty" jsonschema:"Phase number, from 1 to 100. Default: all phases."`
	Page        *int   `json:"page,omitempty" jsonschema:"Page number, from 1 to 10000. Default 1."`
	PageSize    *int   `json:"page_size,omitempty" jsonschema:"Number of node groups on one page, from 1 to 200. Default 100."`
}

type ValidationNodeGroupRunParams struct {
	RunID string `json:"run_id" jsonschema:"Run ID of the node group run. Required."`
}

// handleValidationRuns returns the MCP tool handler for validation_runs. It
// reads the same data as GET /api/v1/screen-test/runs.
func handleValidationRuns(reader validationReader) func(context.Context, *mcp.CallToolRequest, *ValidationRunsParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *ValidationRunsParams) (*mcp.CallToolResult, any, error) {
		query := url.Values{}
		if err := setListParams(query,
			listParam{"script_name", params.ScriptName},
			listParam{"entrypoint_name", params.EntrypointName},
			listParam{"requested_by", params.RequestedBy},
			listParam{"tags", params.Tags},
			listParam{"workflow_id", params.WorkflowID},
		); err != nil {
			return nil, nil, err
		}
		setStringParam(query, "run_id", params.RunID)
		setStringParam(query, "sort_dir", params.SortDir)
		setIntParam(query, "page", params.Page)
		setIntParam(query, "page_size", params.PageSize)
		page, err := reader.Runs(ctx, query)
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(page)
	}
}

// handleValidationTestResults returns the MCP tool handler for
// validation_test_results. It reads the same data as
// GET /api/v1/screen-test/test-results.
func handleValidationTestResults(reader validationReader) func(context.Context, *mcp.CallToolRequest, *ValidationTestResultsParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *ValidationTestResultsParams) (*mcp.CallToolResult, any, error) {
		query := url.Values{}
		if err := setListParams(query,
			listParam{"host_status", params.HostStatus},
			listParam{"tags", params.Tags},
		); err != nil {
			return nil, nil, err
		}
		setStringParam(query, "datacenter_node_id", params.DatacenterNodeID)
		setStringParam(query, "workflow_id", params.WorkflowID)
		setStringParam(query, "child_run_id", params.ChildRunID)
		setStringParam(query, "from", params.From)
		setStringParam(query, "to", params.To)
		setStringParam(query, "sort", params.Sort)
		setStringParam(query, "sort_dir", params.SortDir)
		setIntParam(query, "page", params.Page)
		setIntParam(query, "page_size", params.PageSize)
		page, err := reader.TestResults(ctx, query)
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(page)
	}
}

// handleValidationRunSummaries returns the MCP tool handler for
// validation_run_summaries. It reads the same data as
// GET /api/v1/screen-test/runs/{workflowID}/summaries.
func handleValidationRunSummaries(reader validationReader) func(context.Context, *mcp.CallToolRequest, *ValidationRunPageParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *ValidationRunPageParams) (*mcp.CallToolResult, any, error) {
		if params.WorkflowID == "" {
			return nil, nil, errors.New("workflow_id is required")
		}
		page, err := reader.RunSummaries(ctx, params.WorkflowID, pageQuery(params.Page, params.PageSize))
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(page)
	}
}

// handleValidationRunFailures returns the MCP tool handler for
// validation_run_failures. It reads the same data as
// GET /api/v1/screen-test/runs/{workflowID}/failures.
func handleValidationRunFailures(reader validationReader) func(context.Context, *mcp.CallToolRequest, *ValidationRunPageParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *ValidationRunPageParams) (*mcp.CallToolResult, any, error) {
		if params.WorkflowID == "" {
			return nil, nil, errors.New("workflow_id is required")
		}
		page, err := reader.RunFailures(ctx, params.WorkflowID, pageQuery(params.Page, params.PageSize))
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(page)
	}
}

// handleValidationNodeGroups returns the MCP tool handler for
// validation_node_groups. It reads the same data as
// GET /api/v1/screen-test/runs/{workflowID}/node-groups.
func handleValidationNodeGroups(reader validationReader) func(context.Context, *mcp.CallToolRequest, *ValidationNodeGroupsParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *ValidationNodeGroupsParams) (*mcp.CallToolResult, any, error) {
		if params.WorkflowID == "" {
			return nil, nil, errors.New("workflow_id is required")
		}
		query := pageQuery(params.Page, params.PageSize)
		setIntParam(query, "phase_number", params.PhaseNumber)
		page, err := reader.RunNodeGroups(ctx, params.WorkflowID, query)
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(page)
	}
}

// handleValidationNodeGroupRun returns the MCP tool handler for
// validation_node_group_run. It reads the same data as
// GET /api/v1/screen-test/node-group-runs/{runID}.
func handleValidationNodeGroupRun(reader validationReader) func(context.Context, *mcp.CallToolRequest, *ValidationNodeGroupRunParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *ValidationNodeGroupRunParams) (*mcp.CallToolResult, any, error) {
		if params.RunID == "" {
			return nil, nil, errors.New("run_id is required")
		}
		ids, err := reader.NodeGroupRun(ctx, params.RunID)
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(ids)
	}
}

func pageQuery(page, pageSize *int) url.Values {
	query := url.Values{}
	setIntParam(query, "page", page)
	setIntParam(query, "page_size", pageSize)
	return query
}

type listParam struct {
	name   string
	values []string
}

// setListParams rejects an item that contains a comma, because the module
// splits the joined value on commas and the item would become two filters.
// It also rejects an empty list and an empty item, because the module ignores
// them and the call would return the results without that filter.
func setListParams(query url.Values, params ...listParam) error {
	for _, p := range params {
		if p.values != nil && len(p.values) == 0 {
			return fmt.Errorf("%s is an empty list. Omit %s to not filter by it", p.name, p.name)
		}
		for _, v := range p.values {
			if strings.TrimSpace(v) == "" {
				return fmt.Errorf("%s has an empty item. Remove the empty item", p.name)
			}
			if strings.Contains(v, ",") {
				return fmt.Errorf("%s item %q contains a comma. Send each value as a separate item", p.name, v)
			}
		}
		if len(p.values) > 0 {
			query.Set(p.name, strings.Join(p.values, ","))
		}
	}
	return nil
}

func setStringParam(query url.Values, name, value string) {
	if value != "" {
		query.Set(name, value)
	}
}

func setIntParam(query url.Values, name string, value *int) {
	if value != nil {
		query.Set(name, strconv.Itoa(*value))
	}
}
