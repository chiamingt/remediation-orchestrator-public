// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse/httpresponsetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const tenantRunID = "qa-tenant-a:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:http/run"

type tenantRunClient struct {
	client.Client
	workflowID                  string
	describeRunID               string
	alterInfo                   func(*workflowpb.WorkflowExecutionInfo)
	missingInfo                 bool
	queryWorkflowID, queryRunID string
	queryErr, decodeErr         error
	queryCalls                  int
	cancelCalls                 int
	signalCalls                 int
	executeCalls                int
	describeCalls               int
	historyCalls                int
	resolvedRunID               string
	historyRunID                string
	describeErr                 error
	searchAttrData              []byte
}

func (c *tenantRunClient) DescribeWorkflowExecution(_ context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describeCalls++
	c.workflowID, c.describeRunID = workflowID, runID
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	if c.missingInfo {
		return &workflowservice.DescribeWorkflowExecutionResponse{}, nil
	}
	attr := c.searchAttrData
	if attr == nil {
		attr = []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)
	}
	info := &workflowpb.WorkflowExecutionInfo{
		Status:    enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: c.resolvedRunID},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			core.SearchAttributeTenantUUID: {Data: attr},
		}},
	}
	if c.alterInfo != nil {
		c.alterInfo(info)
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: info}, nil
}

type emptyTenantHistory struct{ client.HistoryEventIterator }

func (emptyTenantHistory) HasNext() bool { return false }

func (c *tenantRunClient) GetWorkflowHistory(_ context.Context, _ string, runID string, _ bool, _ enums.HistoryEventFilterType) client.HistoryEventIterator {
	c.historyCalls++
	c.historyRunID = runID
	return emptyTenantHistory{}
}

func (c *tenantRunClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
	c.executeCalls++
	return fakeWorkflowRun{id: opts.ID}, nil
}

func (c *tenantRunClient) QueryWorkflow(_ context.Context, workflowID, runID, _ string, _ ...interface{}) (converter.EncodedValue, error) {
	c.queryCalls++
	c.queryWorkflowID, c.queryRunID = workflowID, runID
	return tenantRunQueryValue{c.decodeErr}, c.queryErr
}

type tenantRunQueryValue struct{ err error }

func (tenantRunQueryValue) HasValue() bool { return true }

func (v tenantRunQueryValue) Get(valuePtr interface{}) error {
	if v.err != nil {
		return v.err
	}
	return json.Unmarshal([]byte(`{"owner":"tenant-a"}`), valuePtr)
}

func (c *tenantRunClient) CancelWorkflow(_ context.Context, _, _ string) error {
	c.cancelCalls++
	return nil
}

func (c *tenantRunClient) SignalWorkflow(_ context.Context, _, _, _ string, _ interface{}) error {
	c.signalCalls++
	return nil
}

const (
	workflowStatusPath = "/api/v1/script/qa.star/workflow/status"
	workflowQueryPath  = "/api/v1/script/qa.star/qa/workflow/query"
)

var workflowReadRoutes = []struct{ name, path string }{
	{"status", workflowStatusPath},
	{"query", workflowQueryPath},
}

func TestWorkflowRunHandlersRespectSelectedTenant(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	owner := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	for _, mode := range []workflowexec.Mode{workflowexec.ModeSingle, workflowexec.ModeMulti} {
		ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(mode)
		for _, route := range workflowReadRoutes {
			for _, tc := range []struct {
				name, suffix, resolved string
			}{
				{"current", "", "run-b"},
				{"empty", "&run_id=", "run-b"},
				{"explicit old", "&run_id=run-a", "run-a"},
				{"explicit current", "&run_id=run-b", "run-b"},
			} {
				t.Run(string(mode)+"/"+route.name+"/"+tc.name, func(t *testing.T) {
					fake := &tenantRunClient{resolvedRunID: tc.resolved}
					ctx := temporalutil.WithClient(t.Context(), fake)
					if mode == workflowexec.ModeMulti {
						ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{owner}})
					} else {
						fake.searchAttrData = []byte{}
					}
					req := httptest.NewRequestWithContext(ctx, http.MethodGet, route.path+"?workflow_id="+tenantRunID+tc.suffix, nil)
					rec := httpresponsetest.Serve(t, mux, req, "application/json")
					if fake.describeCalls != 1 || fake.workflowID != tenantRunID || fake.describeRunID != req.URL.Query().Get("run_id") {
						t.Fatalf("Describe calls=%d workflow=%q run=%q", fake.describeCalls, fake.workflowID, fake.describeRunID)
					}
					var got WorkflowQueryResponse
					if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK || got.WorkflowID != tenantRunID || got.RunID != tc.resolved || got.Status != "WORKFLOW_EXECUTION_STATUS_COMPLETED" {
						t.Fatalf("HTTP %d %s: %v", rec.Code, rec.Body, err)
					}
					if route.path == workflowQueryPath {
						if fake.queryCalls != 1 || fake.queryWorkflowID != tenantRunID || fake.queryRunID != tc.resolved || !strings.Contains(rec.Body.String(), `"owner":"tenant-a"`) {
							t.Fatalf("Query calls=%d workflow=%q run=%q body=%s", fake.queryCalls, fake.queryWorkflowID, fake.queryRunID, rec.Body)
						}
					} else if fake.queryCalls != 0 || got.QueryResult != nil {
						t.Fatalf("unexpected query for status: calls=%d body=%s", fake.queryCalls, rec.Body)
					}
				})
			}
		}
	}
}

func TestWorkflowReadsRejectInvalidExecution(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	owner := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	other := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	for _, route := range workflowReadRoutes {
		t.Run(route.name+"/unresolved current", func(t *testing.T) {
			for _, fake := range []*tenantRunClient{{missingInfo: true}, {searchAttrData: []byte{}}} {
				req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), http.MethodGet, route.path+"?workflow_id=target", nil)
				rec := httpresponsetest.Serve(t, mux, req, "application/json")
				httpresponsetest.AssertError(t, rec, http.StatusInternalServerError, "Failed to describe workflow", "", true)
				if fake.describeCalls != 1 || fake.queryCalls != 0 {
					t.Fatalf("Describe=%d Query=%d", fake.describeCalls, fake.queryCalls)
				}
			}
		})
		for _, tc := range []struct {
			name      string
			tenant    uuid.UUID
			execution *commonpb.WorkflowExecution
			want      int
		}{
			{"missing execution", owner, nil, http.StatusInternalServerError},
			{"missing workflow", owner, &commonpb.WorkflowExecution{RunId: "run-a"}, http.StatusInternalServerError},
			{"missing run", owner, &commonpb.WorkflowExecution{WorkflowId: tenantRunID}, http.StatusInternalServerError},
			{"wrong workflow", owner, &commonpb.WorkflowExecution{WorkflowId: "different", RunId: "run-a"}, http.StatusInternalServerError},
			{"wrong run", owner, &commonpb.WorkflowExecution{WorkflowId: tenantRunID, RunId: "run-b"}, http.StatusInternalServerError},
			{"other tenant", other, &commonpb.WorkflowExecution{WorkflowId: tenantRunID, RunId: "run-a"}, http.StatusNotFound},
			{"other tenant wrong run", other, &commonpb.WorkflowExecution{WorkflowId: tenantRunID, RunId: "run-b"}, http.StatusNotFound},
		} {
			t.Run(route.name+"/"+tc.name, func(t *testing.T) {
				for _, accept := range []string{"text/plain", "application/json"} {
					fake := &tenantRunClient{alterInfo: func(info *workflowpb.WorkflowExecutionInfo) { info.Execution = tc.execution }}
					ctx := tenant.NewContext(temporalutil.WithClient(t.Context(), fake), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tc.tenant}})
					req := httptest.NewRequestWithContext(ctx, http.MethodGet, route.path+"?workflow_id="+tenantRunID+"&run_id=run-a", nil)
					req.Header.Set("X-Tenant-UUID", tc.tenant.String())
					rec := httpresponsetest.Serve(t, mux, req, accept)
					message := "Failed to describe workflow"
					if tc.want == http.StatusNotFound {
						message = "workflow not found"
					}
					httpresponsetest.AssertError(t, rec, tc.want, message, "", accept == "application/json")
					if fake.describeCalls != 1 || fake.workflowID != tenantRunID || fake.describeRunID != "run-a" || fake.queryCalls != 0 {
						t.Fatalf("Describe calls=%d workflow=%q run=%q, Query calls=%d", fake.describeCalls, fake.workflowID, fake.describeRunID, fake.queryCalls)
					}
				}
			})
		}
	}
}

func TestWorkflowReadsRequireScriptReadAndWorkflowID(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	protected := http.NewServeMux()
	ss.RegisterRoutes(authz.NewAuthorizedMux(protected, authz.NewRBACAuthorizer()))
	for _, route := range workflowReadRoutes {
		t.Run(route.name, func(t *testing.T) {
			fake := &tenantRunClient{}
			ctx := temporalutil.WithClient(t.Context(), fake)
			req := httptest.NewRequestWithContext(token.ContextWithClaims(ctx, &token.Claims{}), http.MethodGet, route.path+"?workflow_id=target", nil)
			rec := httpresponsetest.Serve(t, protected, req, "application/json")
			var denied struct{ Error, Scope string }
			if err := json.Unmarshal(rec.Body.Bytes(), &denied); err != nil || rec.Code != http.StatusForbidden || denied.Error != "forbidden" || denied.Scope != rbac.ScopeScriptRead {
				t.Fatalf("missing scope: HTTP %d %s: %v", rec.Code, rec.Body, err)
			}
			for _, accept := range []string{"text/plain", "application/json"} {
				req := httptest.NewRequestWithContext(ctx, http.MethodGet, route.path+"?run_id=run-a", nil)
				rec := httpresponsetest.Serve(t, mux, req, accept)
				httpresponsetest.AssertError(t, rec, http.StatusBadRequest, "workflow_id must be provided", "", accept == "application/json")
			}
			if fake.describeCalls != 0 || fake.queryCalls != 0 {
				t.Fatalf("rejected requests reached Temporal: Describe=%d Query=%d", fake.describeCalls, fake.queryCalls)
			}
		})
	}
}

func TestWorkflowReadsKeepBackendErrorsPrivate(t *testing.T) {
	logger, logs := httpresponsetest.NewLogger(t)
	mux := testScriptServerMux(&ScriptServer{logger: logger})
	const private = "private-backend-detail"
	for _, tc := range []struct {
		name, path                       string
		describeErr, queryErr, decodeErr error
		message                          string
	}{
		{"status describe", workflowStatusPath, serviceerror.NewUnavailable(private), nil, nil, "Failed to describe workflow"},
		{"query describe", workflowQueryPath, serviceerror.NewUnavailable(private), nil, nil, "Failed to describe workflow"},
		{"pinned query", workflowQueryPath, nil, serviceerror.NewNotFound(private), nil, "Failed to query or decode workflow"},
		{"decode", workflowQueryPath, nil, nil, errors.New(private), "Failed to query or decode workflow"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, accept := range []string{"text/plain", "application/json"} {
				fake := &tenantRunClient{
					searchAttrData: []byte{}, resolvedRunID: "run-a",
					describeErr: tc.describeErr, queryErr: tc.queryErr, decodeErr: tc.decodeErr,
				}
				req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), http.MethodGet, tc.path+"?workflow_id=target", nil)
				mark := logs.Mark()
				rec := httpresponsetest.Serve(t, mux, req, accept)
				httpresponsetest.AssertError(t, rec, http.StatusInternalServerError, tc.message, "", accept == "application/json")
				httpresponsetest.AssertPrivate(t, logs, mark, private, rec.Body.String())
				if fake.describeCalls != 1 || tc.describeErr != nil && fake.queryCalls != 0 {
					t.Fatalf("Describe=%d Query=%d", fake.describeCalls, fake.queryCalls)
				}
				if tc.describeErr == nil && (fake.queryCalls != 1 || fake.queryWorkflowID != "target" || fake.queryRunID != "run-a") {
					t.Fatalf("Query calls=%d workflow=%q run=%q", fake.queryCalls, fake.queryWorkflowID, fake.queryRunID)
				}
			}
		})
	}
}

func TestWorkflowRunActionsRespectSelectedTenant(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	for _, endpoint := range []struct {
		name, method, path string
		body               []byte
		contentType        string
	}{
		{"cancel", http.MethodPost, "/api/v1/workflow/cancel", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID}), "multipart/form-data"},
		{"command", http.MethodPost, "/api/v1/script/command", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID, "command": "cancel"}), "multipart/form-data"},
		{"analysis", http.MethodGet, "/api/v1/script/debug?workflow_id=" + tenantRunID, nil, ""},
		{"analysis download", http.MethodGet, "/api/v1/script/debug/download?workflow_id=" + tenantRunID, nil, ""},
		{"bulk cancel query", http.MethodGet, "/api/v1/script/bulk_cancel_workflow/" + url.PathEscape(tenantRunID), nil, ""},
		{"bulk restart query", http.MethodGet, "/api/v1/script/bulk_restart_workflow/" + url.PathEscape(tenantRunID), nil, ""},
		{"bulk terminate query", http.MethodGet, "/api/v1/script/bulk_terminate_workflow/" + url.PathEscape(tenantRunID), nil, ""},
		{"bulk cancel", http.MethodPost, "/api/v1/script/bulk_cancel_workflow", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), "application/json"},
		{"bulk restart", http.MethodPost, "/api/v1/script/bulk_restart_workflow", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), "application/json"},
		{"bulk terminate", http.MethodPost, "/api/v1/script/bulk_terminate_workflow", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), "application/json"},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &tenantRunClient{}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})
			req := httptest.NewRequestWithContext(ctx, endpoint.method, endpoint.path, bytes.NewReader(endpoint.body))
			req.Header.Set("X-Tenant-UUID", tenantB.String())
			if endpoint.contentType == "multipart/form-data" {
				req.Header.Set("Content-Type", "multipart/form-data; boundary=tenant-test")
			} else if endpoint.contentType != "" {
				req.Header.Set("Content-Type", endpoint.contentType)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound || fake.queryCalls != 0 || fake.cancelCalls != 0 || fake.signalCalls != 0 || fake.executeCalls != 0 || fake.historyCalls != 0 {
				t.Fatalf("status = %d, query = %d, cancel = %d, signal = %d, execute = %d: %s", rec.Code, fake.queryCalls, fake.cancelCalls, fake.signalCalls, fake.executeCalls, rec.Body.String())
			}
		})
	}
}

func TestWorkflowRunActionsAllowOwner(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	for _, endpoint := range []struct {
		name, method, path, contentType string
		body                            []byte
		wantCall                        func(*tenantRunClient) int
	}{
		{"cancel", http.MethodPost, "/api/v1/workflow/cancel", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID}), func(c *tenantRunClient) int { return c.cancelCalls }},
		{"command", http.MethodPost, "/api/v1/script/command", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID, "command": "cancel"}), func(c *tenantRunClient) int { return c.signalCalls }},
		{"bulk cancel", http.MethodPost, "/api/v1/script/bulk_cancel_workflow", "application/json", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), func(c *tenantRunClient) int { return c.executeCalls }},
		{"bulk restart", http.MethodPost, "/api/v1/script/bulk_restart_workflow", "application/json", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), func(c *tenantRunClient) int { return c.executeCalls }},
		{"bulk terminate", http.MethodPost, "/api/v1/script/bulk_terminate_workflow", "application/json", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), func(c *tenantRunClient) int { return c.executeCalls }},
		{"bulk cancel query", http.MethodGet, "/api/v1/script/bulk_cancel_workflow/" + url.PathEscape(tenantRunID), "", nil, func(c *tenantRunClient) int { return c.queryCalls }},
		{"bulk restart query", http.MethodGet, "/api/v1/script/bulk_restart_workflow/" + url.PathEscape(tenantRunID), "", nil, func(c *tenantRunClient) int { return c.queryCalls }},
		{"bulk terminate query", http.MethodGet, "/api/v1/script/bulk_terminate_workflow/" + url.PathEscape(tenantRunID), "", nil, func(c *tenantRunClient) int { return c.queryCalls }},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &tenantRunClient{}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}, TenantID: "qa-tenant-a"})
			req := httptest.NewRequestWithContext(ctx, endpoint.method, endpoint.path, bytes.NewReader(endpoint.body))
			req.Header.Set("X-Tenant-UUID", tenantA.String())
			req.Header.Set("Content-Type", endpoint.contentType)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || endpoint.wantCall(fake) != 1 {
				t.Fatalf("status = %d, operation calls = %d: %s", rec.Code, endpoint.wantCall(fake), rec.Body.String())
			}
		})
	}
}

func TestWorkflowAnalysisRequiresDescribeBeforeReplay(t *testing.T) {
	for _, missing := range []bool{false, true} {
		name := "existing owner"
		if missing {
			name = "unverifiable archived run"
		}
		t.Run(name, func(t *testing.T) {
			ss, _, mux := setupScriptServerTest(t)
			ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
			fake := &tenantRunClient{}
			if missing {
				fake.describeErr = serviceerror.NewNotFound("purged")
			}
			ctx := temporalutil.WithClient(t.Context(), fake)
			selectedTenant := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
			if missing {
				selectedTenant = uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
			}
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selectedTenant}})
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/script/debug?workflow_id="+url.QueryEscape(tenantRunID), nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if missing {
				if rec.Code != http.StatusNotFound || fake.describeCalls != 1 || fake.historyCalls != 0 {
					t.Fatalf("missing status = %d, describe = %d, history = %d: %s", rec.Code, fake.describeCalls, fake.historyCalls, rec.Body.String())
				}
			} else if rec.Code != http.StatusInternalServerError || fake.describeCalls != 1 || fake.historyCalls != 1 || !strings.Contains(rec.Body.String(), "history is empty") {
				t.Fatalf("owner status = %d, describe = %d, history = %d: %s", rec.Code, fake.describeCalls, fake.historyCalls, rec.Body.String())
			}
		})
	}
}

func TestWorkflowRunWithoutTenantAttributeIsNotVisibleToOtherTenant(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	for _, route := range workflowReadRoutes {
		for _, selected := range []struct {
			name   string
			tenant uuid.UUID
			want   int
		}{
			{"non-default tenant", uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"), http.StatusNotFound},
			{"legacy default tenant", tenant.DefaultTenantUUID, http.StatusOK},
		} {
			t.Run(route.name+"/"+selected.name, func(t *testing.T) {
				fake := &tenantRunClient{resolvedRunID: "legacy-run", alterInfo: func(info *workflowpb.WorkflowExecutionInfo) { info.SearchAttributes = nil }}
				ctx := tenant.NewContext(temporalutil.WithClient(t.Context(), fake), &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.tenant}})
				req := httptest.NewRequestWithContext(ctx, http.MethodGet, route.path+"?workflow_id=legacy", nil)
				req.Header.Set("X-Tenant-UUID", selected.tenant.String())
				rec := httpresponsetest.Serve(t, mux, req, "application/json")
				wantQueries := 0
				if route.path == workflowQueryPath && selected.want == http.StatusOK {
					wantQueries = 1
				}
				if rec.Code != selected.want || fake.describeCalls != 1 || fake.queryCalls != wantQueries {
					t.Fatalf("HTTP %d, Describe=%d Query=%d: %s", rec.Code, fake.describeCalls, fake.queryCalls, rec.Body)
				}
			})
		}
	}
}

func TestWorkflowStatusMissingRunKeepsServerError(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	for _, mode := range []workflowexec.Mode{workflowexec.ModeSingle, workflowexec.ModeMulti} {
		ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(mode)
		for _, route := range workflowReadRoutes {
			t.Run(string(mode)+"/"+route.name, func(t *testing.T) {
				fake := &tenantRunClient{describeErr: serviceerror.NewNotFound("missing")}
				ctx := temporalutil.WithClient(t.Context(), fake)
				if mode == workflowexec.ModeMulti {
					ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")}, TenantID: "tenant-a"})
				}
				req := httptest.NewRequestWithContext(ctx, http.MethodGet, route.path+"?workflow_id=target&run_id=unknown", nil)
				rec := httpresponsetest.Serve(t, mux, req, "application/json")
				httpresponsetest.AssertError(t, rec, http.StatusInternalServerError, "Failed to describe workflow", "", true)
				if fake.describeCalls != 1 || fake.describeRunID != "unknown" || fake.queryCalls != 0 {
					t.Fatalf("Describe=%d run=%q Query=%d", fake.describeCalls, fake.describeRunID, fake.queryCalls)
				}
			})
		}
	}
}

func TestSingleTenantRunActionsCheckLegacyOwner(t *testing.T) {
	_, _, mux := setupScriptServerTest(t)
	for _, endpoint := range []struct {
		name, path, contentType string
		body                    []byte
	}{
		{"cancel", "/api/v1/workflow/cancel", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": "legacy"})},
		{"command", "/api/v1/script/command", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": "legacy", "command": "cancel"})},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &tenantRunClient{searchAttrData: []byte{}}
			req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), http.MethodPost, endpoint.path, bytes.NewReader(endpoint.body))
			req.Header.Set("Content-Type", endpoint.contentType)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || fake.describeCalls != 1 {
				t.Fatalf("status = %d, describe calls = %d: %s", rec.Code, fake.describeCalls, rec.Body.String())
			}
		})
	}
}

func TestBulkStartChecksUnverifiedTargets(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		wantStatus   int
		wantExecutes int
	}{
		{"missing", serviceerror.NewNotFound("missing"), http.StatusOK, 1},
		{"invalid run ID", serviceerror.NewInvalidArgument("Invalid RunId."), http.StatusOK, 1},
		{"unavailable", serviceerror.NewUnavailable("describe unavailable"), http.StatusInternalServerError, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ss, _, mux := setupScriptServerTest(t)
			ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
			var logs bytes.Buffer
			ss.logger = slog.New(slog.NewJSONHandler(&logs, nil))
			fake := &tenantRunClient{describeErr: tc.err}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{
				SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")},
				TenantID:        "tenant-a",
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/script/bulk_cancel_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"target","run_id":"run-1"}],"reason":"test"}`))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus || fake.describeCalls != 1 || fake.executeCalls != tc.wantExecutes {
				t.Fatalf("status=%d describes=%d executes=%d: %s", rec.Code, fake.describeCalls, fake.executeCalls, rec.Body.String())
			}
			var entry map[string]any
			if err := json.NewDecoder(&logs).Decode(&entry); err != nil {
				t.Fatalf("expected structured Describe warning: %v", err)
			}
			if entry["level"] != "WARN" || entry["workflow_id"] != "target" || entry["run_id"] != "run-1" || entry["operation"] != "cancel" || entry["error"] != tc.err.Error() {
				t.Fatalf("unexpected Describe warning: %v", entry)
			}
		})
	}
}

func TestSingleTenantBulkStartKeepsMissingTargets(t *testing.T) {
	_, _, mux := setupScriptServerTest(t)
	fake := &tenantRunClient{describeErr: serviceerror.NewNotFound("missing")}
	req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), http.MethodPost, "/api/v1/script/bulk_cancel_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"missing"},{"workflow_id":""}],"reason":"test"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || fake.describeCalls != 1 || fake.executeCalls != 1 {
		t.Fatalf("status = %d, describe calls = %d, execute calls = %d: %s", rec.Code, fake.describeCalls, fake.executeCalls, rec.Body.String())
	}
}

func TestMultiTenantBulkStartKeepsMissingTargets(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	fake := &tenantRunClient{describeErr: serviceerror.NewNotFound("missing")}
	ctx := temporalutil.WithClient(t.Context(), fake)
	ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}, TenantID: "tenant-a"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/script/bulk_cancel_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"missing"},{"workflow_id":""}],"reason":"test"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || fake.describeCalls != 1 || fake.executeCalls != 1 {
		t.Fatalf("status = %d, describe calls = %d, execute calls = %d: %s", rec.Code, fake.describeCalls, fake.executeCalls, rec.Body.String())
	}
}

func workflowTenantForm(t *testing.T, values map[string]string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	_ = w.SetBoundary("tenant-test")
	for key, value := range values {
		if err := w.WriteField(key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}
