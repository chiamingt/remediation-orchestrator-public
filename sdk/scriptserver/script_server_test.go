// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantmanager"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestWriteScriptMutationErrorManagedConflict(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeScriptMutationError(recorder, store.ErrScriptsManaged)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
	if got := strings.TrimSpace(recorder.Body.String()); got != "legacy script writes are disabled for this tenant" {
		t.Fatalf("body = %q", got)
	}
}

func testScriptServerMux(ss *ScriptServer) *http.ServeMux {
	mux := http.NewServeMux()
	authMux := authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer())
	ss.RegisterRoutes(authMux)
	return mux
}

func setupScriptServerTest(t *testing.T) (*ScriptServer, *mockstore.MockStore, *http.ServeMux) {
	t.Helper()

	logger := slogt.New(t)
	rt := scriptrt.NewRuntime(logger)
	mockStore := mockstore.NewMockStore(mockstore.MockStoreData{})
	rt.LoadModules(scriptrt.NewModules(scriptrt.WithBuiltin(workflows.NewModule(mockStore))))

	mockTenantStore := tenantstore.NewMockTenantStore()
	mockTenantStore.UpsertDefaultTenant(context.Background(), tenant.DefaultTenantUUID, "default", "")
	tm := tenantmanager.NewTenantManager(mockTenantStore)
	maestro := core.New(mockStore, rt, worker.NewMockWorker(), nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	ss, err := NewScriptServer(logger, "", "", maestro, func(ctx context.Context, tenantID string, _ tenant.ConfigRef) (string, error) {
		return tm.GetDynamicConfig(ctx, tenantID)
	}, nil)
	if err != nil {
		t.Fatalf("failed to create script server: %v", err)
	}

	mux := testScriptServerMux(ss)
	return ss, mockStore, mux
}

type fakeLaunchClient struct {
	client.Client
	launchArgs []any
}

func (fakeLaunchClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{}}, nil
}

func (c *fakeLaunchClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ any, args ...any) (client.WorkflowRun, error) {
	c.launchArgs = args
	return fakeWorkflowRun{id: opts.ID}, nil
}

type fakeWorkflowRun struct {
	client.WorkflowRun
	id string
}

func (r fakeWorkflowRun) GetID() string { return r.id }

func (r fakeWorkflowRun) GetFirstExecutionRunID() string { return r.GetRunID() }

func (r fakeWorkflowRun) GetRunID() string { return "test-run" }

func TestBulkOperationUsesAuthenticatedActor(t *testing.T) {
	for _, op := range []bulkOperationType{bulkOpRestart, bulkOpCancel, bulkOpTerminate} {
		for _, suppliedUser := range []string{"", "forged@example.com"} {
			t.Run(string(op)+"/"+suppliedUser, func(t *testing.T) {
				ss, _, _ := setupScriptServerTest(t)
				temporalClient := &fakeLaunchClient{}
				ctx := temporalutil.WithClient(context.Background(), temporalClient)
				ctx = token.ContextWithClaims(ctx, &token.Claims{Email: "caller@example.com"})
				payload, err := json.Marshal(StartBulkRestartWorkflowRequest{
					Workflows: []WorkflowIdentifier{{WorkflowID: "workflow", RunID: "run"}},
					Reason:    "test operation", UserEmail: suppliedUser,
				})
				if err != nil {
					t.Fatal(err)
				}
				req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload)).WithContext(ctx)
				rec := httptest.NewRecorder()
				ss.startBulkOperationWorkflow(rec, req, op)
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
				}
				if len(temporalClient.launchArgs) != 1 {
					t.Fatalf("launch args = %v", temporalClient.launchArgs)
				}
				encoded, err := json.Marshal(temporalClient.launchArgs[0])
				if err != nil {
					t.Fatal(err)
				}
				var actual StartBulkRestartWorkflowRequest
				if err := json.Unmarshal(encoded, &actual); err != nil {
					t.Fatal(err)
				}
				if actual.UserEmail != "caller@example.com" {
					t.Fatalf("workflow actor = %q", actual.UserEmail)
				}
			})
		}
	}
}

func TestWorkflowPagesUseTenantTemporalUIBaseURL(t *testing.T) {
	serverTemporalUIBaseURL := "https://server.example/temporal/namespaces/default/"
	tenantTemporalUIBaseURL := "https://tenant.example/temporal/namespaces/default/"
	grafanaBasePath := "https://metrics.example/d/workflow?orgId=1"
	ss := &ScriptServer{
		temporalUIBaseURL: serverTemporalUIBaseURL,
		grafanaBasePath:   grafanaBasePath,
	}
	mux := testScriptServerMux(ss)

	tests := []struct {
		name        string
		path        string
		defaultView string
	}{
		{
			name:        "analysis",
			path:        "/script/analysis?workflow_id=workflow-id&run_id=run-id",
			defaultView: "split",
		},
		{
			name:        "debug",
			path:        "/script/debug?workflow_id=workflow-id&run_id=run-id",
			defaultView: "debugger",
		},
		{
			name:        "timeline",
			path:        "/script/timeline?workflow_id=workflow-id&run_id=run-id",
			defaultView: "timeline",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
				TemporalUIBaseURL: tenantTemporalUIBaseURL,
			})
			ctx = rbac.ContextWithScopeChecker(ctx, func(_ context.Context, scope string) bool {
				return scope == rbac.ScopeSiteAdmin
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, test.path, nil)
			recorder := httptest.NewRecorder()

			mux.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
			}
			body := recorder.Body.String()
			if !strings.Contains(body, `data-temporal-ui-base-url="`+tenantTemporalUIBaseURL+`"`) {
				t.Errorf("body does not contain tenant Temporal UI base URL")
			}
			if strings.Contains(body, serverTemporalUIBaseURL) {
				t.Errorf("body contains server Temporal UI base URL")
			}
			if !strings.Contains(body, `data-grafana-base-path="`+grafanaBasePath+`"`) {
				t.Error("body does not contain the configured Grafana base path")
			}
			if !strings.Contains(body, `id="workflow-analysis-root"`) {
				t.Error("body does not contain the workflow analysis root")
			}
			if !strings.Contains(body, `data-default-view="`+test.defaultView+`"`) {
				t.Errorf("body does not contain default view %q", test.defaultView)
			}
		})
	}
}

func TestWorkflowAnalysisPageAcceptsExplicitView(t *testing.T) {
	ss := &ScriptServer{}
	mux := testScriptServerMux(ss)
	req := httptest.NewRequest(http.MethodGet, "/script/analysis?view=timeline", nil)
	recorder := httptest.NewRecorder()

	mux.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), `data-default-view="timeline"`) {
		t.Error("body does not contain the requested timeline view")
	}

	req = httptest.NewRequest(http.MethodGet, "/script/analysis", nil)
	recorder = httptest.NewRecorder()
	mux.ServeHTTP(recorder, req)
	if !strings.Contains(recorder.Body.String(), `data-default-view="split"`) {
		t.Error("body does not contain the route default after an explicit view request")
	}
}

func TestWorkflowAnalysisPageAllowsMissingWorkflowID(t *testing.T) {
	ss := &ScriptServer{}
	req := httptest.NewRequest(http.MethodGet, "/script/analysis", nil)
	recorder := httptest.NewRecorder()

	testScriptServerMux(ss).ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), `id="workflow-analysis-root"`) {
		t.Error("body does not contain the workflow analysis root")
	}
}

func TestAddNewScript(t *testing.T) {
	logger := slogt.New(t)
	rt := scriptrt.NewRuntime(logger)
	mockStore := mockstore.NewMockStore(mockstore.MockStoreData{})
	rt.LoadModules(scriptrt.NewModules(scriptrt.WithBuiltin(workflows.NewModule(mockStore))))

	maestro := core.New(mockStore, rt, worker.NewMockWorker(), nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	mockTenantStore := tenantstore.NewMockTenantStore()
	mockTenantStore.UpsertDefaultTenant(context.Background(), tenant.DefaultTenantUUID, "default", "")
	tm := tenantmanager.NewTenantManager(mockTenantStore)
	ss, err := NewScriptServer(logger, "", "", maestro, func(ctx context.Context, tenantID string, _ tenant.ConfigRef) (string, error) {
		return tm.GetDynamicConfig(ctx, tenantID)
	}, nil)
	if err != nil {
		t.Fatalf("failed to create script server: %v", err)
	}

	testCases := []struct {
		scriptName       string
		scriptContents   string
		expectedResponse int
	}{
		{
			scriptName: "valid.star",
			scriptContents: `
def main():
	print("Hello, world!")

wf = register_workflow(main)
`,
			expectedResponse: http.StatusOK,
		},
		{
			scriptName: "invalid_args.star",
			scriptContents: `
def main():
	print("Hello, world!")

wf = register_workflow(main, "invalid_args")
`,
			expectedResponse: http.StatusBadRequest,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.scriptName, func(t *testing.T) {
			mux := testScriptServerMux(ss)

			req := httptest.NewRequest("POST", "/api/v1/script/"+tc.scriptName, strings.NewReader(tc.scriptContents))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != tc.expectedResponse {
				t.Fatalf("expected response code %d, got %d: %v", tc.expectedResponse, rec.Code, rec.Body.String())
			}

			if rec.Code == http.StatusOK {
				if _, err := mockStore.GetLatestVersionOfScript(context.Background(), tc.scriptName); err != nil {
					t.Fatalf("failed to get script: %v", err)
				}
			} else {
				if _, err := mockStore.GetLatestVersionOfScript(context.Background(), tc.scriptName); err == nil {
					t.Fatalf("expected script to not be found")
				}
			}
		})
	}
}

func TestDeleteScript(t *testing.T) {
	_, scriptStore, mux := setupScriptServerTest(t)

	if _, err := scriptStore.AddNewScript(t.Context(), "delete-me.star", "contents", store.DefaultUser); err != nil {
		t.Fatalf("add script: %v", err)
	}

	req := httptest.NewRequest(http.MethodDelete, "/api/v1/script/delete-me.star", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if _, err := scriptStore.GetLatestVersionOfScript(t.Context(), "delete-me.star"); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("GetLatestVersionOfScript error = %v, want ErrRowNotFound", err)
	}
}

func TestGetScriptDeletionSummary(t *testing.T) {
	_, scriptStore, mux := setupScriptServerTest(t)
	const scriptName = "delete-me.star"

	if _, err := scriptStore.AddNewScript(t.Context(), scriptName, "contents", store.DefaultUser); err != nil {
		t.Fatalf("add script: %v", err)
	}
	if err := scriptStore.UpsertWorkflow(t.Context(), scriptName, "disabled_workflow", nil); err != nil {
		t.Fatalf("add disabled workflow: %v", err)
	}
	if err := scriptStore.DisableWorkflow(t.Context(), scriptName, "disabled_workflow"); err != nil {
		t.Fatalf("disable workflow: %v", err)
	}
	if err := scriptStore.UpsertWorkflow(t.Context(), scriptName, "enabled_workflow", nil); err != nil {
		t.Fatalf("add enabled workflow: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/scripts/"+scriptName+"/deletion-summary", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var summary store.ScriptDeletionSummary
	if err := json.NewDecoder(rec.Body).Decode(&summary); err != nil {
		t.Fatalf("decode deletion summary: %v", err)
	}
	if got, want := summary.Workflows, []store.ScriptDeletionWorkflow{
		{WorkflowName: "disabled_workflow", Disabled: true},
		{WorkflowName: "enabled_workflow", Disabled: false},
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("workflows = %#v, want %#v", got, want)
	}
}

func TestGetScriptDeletionSummaryEmpty(t *testing.T) {
	_, scriptStore, mux := setupScriptServerTest(t)
	const scriptName = "delete-me.star"

	if _, err := scriptStore.AddNewScript(t.Context(), scriptName, "contents", store.DefaultUser); err != nil {
		t.Fatalf("add script: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/scripts/"+scriptName+"/deletion-summary", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if got, want := rec.Body.String(), "{\"workflows\":[]}\n"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
}

func TestGetScriptDeletionSummaryNotFound(t *testing.T) {
	_, _, mux := setupScriptServerTest(t)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/scripts/missing.star/deletion-summary", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNotFound, rec.Body.String())
	}
}

func TestAddNewScript_MissingLoadDependencyReturnsBadRequest(t *testing.T) {
	_, _, mux := setupScriptServerTest(t)

	req := httptest.NewRequest("POST", "/api/v1/script/test.star", strings.NewReader(`load("missing_dep.star", "x")`+"\n"))
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected response code %d, got %d: %v", http.StatusBadRequest, rec.Code, rec.Body.String())
	}
}

func TestAddNewScript_ReuploadsSameContentWhenDependencyChanges(t *testing.T) {
	_, st, mux := setupScriptServerTest(t)

	postScript := func(name, content string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest("POST", "/api/v1/script/"+name, strings.NewReader(content))
		req.Header.Set("Content-Type", "text/plain")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	if rec := postScript("tools.star", "TOOL = 1\n"); rec.Code != http.StatusOK {
		t.Fatalf("tools v1 upload failed: %d %s", rec.Code, rec.Body.String())
	}

	rootContents := "load(\"tools.star\", \"TOOL\")\nROOT = TOOL\n"
	if rec := postScript("root.star", rootContents); rec.Code != http.StatusOK {
		t.Fatalf("root v1 upload failed: %d %s", rec.Code, rec.Body.String())
	}
	rootV1, err := st.GetLatestVersionOfScript(context.Background(), "root.star")
	if err != nil {
		t.Fatalf("missing root.star v1: %v", err)
	}

	if rec := postScript("tools.star", "TOOL = 2\n"); rec.Code != http.StatusOK {
		t.Fatalf("tools v2 upload failed: %d %s", rec.Code, rec.Body.String())
	}
	toolsV2, err := st.GetLatestVersionOfScript(context.Background(), "tools.star")
	if err != nil {
		t.Fatalf("missing tools.star v2: %v", err)
	}

	if rec := postScript("root.star", rootContents); rec.Code != http.StatusOK {
		t.Fatalf("same-content root upload should repin deps: %d %s", rec.Code, rec.Body.String())
	}
	rootV2, err := st.GetLatestVersionOfScript(context.Background(), "root.star")
	if err != nil {
		t.Fatalf("missing root.star v2: %v", err)
	}
	if rootV2.ID == rootV1.ID {
		t.Fatalf("expected a new root.star version")
	}

	rootV2Deps, err := st.GetScriptDependencies(context.Background(), rootV2.ID)
	if err != nil {
		t.Fatalf("failed to get root v2 deps: %v", err)
	}
	if len(rootV2Deps) != 1 || rootV2Deps[0].DependencyScriptID != toolsV2.ID {
		t.Fatalf("root.star v2 deps mismatch: got %v, want tools v2 %s", rootV2Deps, toolsV2.ID)
	}
}

func TestExecuteScriptEntrypointNullNumericArgs(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	script := `
def main(seconds, ratio=1.0, payload=None):
    """Return the supplied arguments.

    Args:
        seconds: int, requested duration.

    Kwargs:
        ratio: float, scaling factor.
        payload: any, optional data.

    Returns:
        dict: supplied arguments.
    """
    return {"seconds": seconds, "ratio": ratio, "payload": payload}

register_workflow(main)
`
	uploadReq := httptest.NewRequest(http.MethodPost, "/api/v1/script/numeric_args.star", strings.NewReader(script))
	uploadRec := httptest.NewRecorder()
	mux.ServeHTTP(uploadRec, uploadReq)
	if uploadRec.Code != http.StatusOK {
		t.Fatalf("upload status = %d, want %d: %s", uploadRec.Code, http.StatusOK, uploadRec.Body.String())
	}

	for _, test := range []struct {
		name       string
		body       string
		wantStatus int
		wantError  string
	}{
		{
			name:       "null integer is rejected",
			body:       `{"seconds":null}`,
			wantStatus: http.StatusBadRequest,
			wantError:  "argument seconds must be int, got null",
		},
		{
			name:       "null optional float is rejected",
			body:       `{"seconds":1,"ratio":null}`,
			wantStatus: http.StatusBadRequest,
			wantError:  "argument ratio must be float, got null",
		},
		{
			name:       "valid numbers are accepted",
			body:       `{"seconds":1,"ratio":0.5}`,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "zero numbers are accepted",
			body:       `{"seconds":0,"ratio":0}`,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "omitted optional arguments are accepted",
			body:       `{"seconds":1}`,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "null any is accepted",
			body:       `{"seconds":1,"payload":null}`,
			wantStatus: http.StatusAccepted,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			temporalClient := &fakeLaunchClient{}
			ss.m.Client = temporalClient
			req := httptest.NewRequest(http.MethodPost, "/api/v1/script/numeric_args.star/main", strings.NewReader(test.body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != test.wantStatus {
				t.Errorf("status = %d, want %d: %s", rec.Code, test.wantStatus, rec.Body.String())
			}
			if test.wantStatus == http.StatusAccepted {
				if temporalClient.launchArgs == nil {
					t.Fatal("valid request did not start a workflow")
				}
			} else {
				if temporalClient.launchArgs != nil {
					t.Error("invalid request started a workflow")
				}
				if strings.Contains(rec.Body.String(), `"workflow_id"`) {
					t.Error("invalid request returned a workflow ID")
				}
				if got := strings.TrimSpace(rec.Body.String()); got != test.wantError {
					t.Errorf("error = %q, want %q", got, test.wantError)
				}
			}
		})
	}
}

func TestExecuteScriptEntrypointBodyLimit(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.Client = &fakeLaunchClient{}

	script := `
def main(payload):
    """Accept a payload from the request body.

    Args:
        payload: string, data from the request body.

    Returns:
        int: payload length.
    """
    return len(payload)

wf = register_workflow(main)
`
	uploadReq := httptest.NewRequest(http.MethodPost, "/api/v1/script/body_limit.star", strings.NewReader(script))
	uploadRec := httptest.NewRecorder()
	mux.ServeHTTP(uploadRec, uploadReq)
	if uploadRec.Code != http.StatusOK {
		t.Fatalf("upload status = %d, want %d: %s", uploadRec.Code, http.StatusOK, uploadRec.Body.String())
	}

	largeArgs, err := json.Marshal(map[string]string{"payload": strings.Repeat("x", 128<<10)})
	if err != nil {
		t.Fatalf("failed to marshal args: %v", err)
	}

	tests := []struct {
		name       string
		body       []byte
		wantStatus int
	}{
		{
			name:       "body over 64 KB starts the workflow",
			body:       largeArgs,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "body over 1 MB is rejected",
			body:       bytes.Repeat([]byte("x"), maxEntrypointRequestBytes+1),
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		{
			name:       "invalid JSON is rejected",
			body:       []byte("{"),
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/script/body_limit.star/main", bytes.NewReader(test.body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, test.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestMissingScriptPageRedirects(t *testing.T) {
	for _, page := range []struct {
		path    string
		wantURL string
	}{
		{path: "/script/missing.star", wantURL: "/script?script_not_found=1"},
		{path: "/script/missing.star/00000000-0000-0000-0000-000000000001", wantURL: "/script/missing.star"},
		{path: "/script/existing.star/00000000-0000-0000-0000-000000000001", wantURL: "/script/existing.star"},
	} {
		for _, tc := range []struct {
			name     string
			query    string
			tenantID string
		}{
			{name: "single tenant"},
			{name: "tenant switch", query: "?tenant=destination", tenantID: "destination"},
			{name: "context tenant", tenantID: "destination"},
		} {
			for _, htmx := range []bool{false, true} {
				name := page.path + "/" + tc.name
				if htmx {
					name += "/htmx"
				}
				t.Run(name, func(t *testing.T) {
					_, scriptStore, mux := setupScriptServerTest(t)
					if _, err := scriptStore.AddNewScript(t.Context(), "existing.star", "contents", store.DefaultUser); err != nil {
						t.Fatalf("add script: %v", err)
					}
					req := httptest.NewRequest(http.MethodGet, page.path+tc.query, nil)
					if tc.tenantID != "" {
						req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{TenantID: tc.tenantID}))
					}
					wantStatus, header := http.StatusTemporaryRedirect, "Location"
					if htmx {
						req.Header.Set("HX-Request", "true")
						wantStatus, header = http.StatusOK, "HX-Redirect"
					}
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					if rec.Code != wantStatus {
						t.Fatalf("status = %d, want %d: %s", rec.Code, wantStatus, rec.Body.String())
					}
					wantURL, err := url.Parse(page.wantURL)
					if err != nil {
						t.Fatal(err)
					}
					if tc.tenantID != "" {
						query := wantURL.Query()
						query.Set("tenant", tc.tenantID)
						wantURL.RawQuery = query.Encode()
					}
					if got := rec.Header().Get(header); got != wantURL.String() {
						t.Errorf("%s = %q, want %q", header, got, wantURL.String())
					}
				})
			}
		}
	}
}

func TestScriptErrorsDoNotRedirect(t *testing.T) {
	for _, tc := range []struct {
		path       string
		wantStatus int
	}{
		{path: "/script/missing.star/invalid-id", wantStatus: http.StatusBadRequest},
		{path: "/api/v1/script/version/by-id/00000000-0000-0000-0000-000000000001", wantStatus: http.StatusNotFound},
	} {
		t.Run(tc.path, func(t *testing.T) {
			_, _, mux := setupScriptServerTest(t)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if rec.Header().Get("Location") != "" || rec.Header().Get("HX-Redirect") != "" {
				t.Error("unexpected redirect")
			}
		})
	}
}

func TestScriptLinksEscapeNestedScriptNames(t *testing.T) {
	_, scriptStore, mux := setupScriptServerTest(t)
	script, err := scriptStore.AddNewScript(t.Context(), "plans/network#1/healthcheck.star", "contents", store.DefaultUser)
	if err != nil {
		t.Fatalf("add script: %v", err)
	}
	const escapedName = "plans%2Fnetwork%231%2Fhealthcheck.star"

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/script/"+escapedName, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("script page status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if want := `href="/script/` + escapedName + `"`; !strings.Contains(rec.Body.String(), want) {
		t.Errorf("script page does not contain %s", want)
	}

	for _, tc := range []struct {
		path string
		form url.Values
	}{
		{"/api/v1/script/version/" + script.ID.String() + "/update-percentage", url.Values{"percentage": {"100"}, "designation": {string(store.ScriptVersionDesignationLatest)}}},
		{"/api/v1/script/" + script.ID.String() + "/tags", url.Values{"tags": {"network"}}},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("POST %s status = %d, want %d: %s", tc.path, rec.Code, http.StatusSeeOther, rec.Body.String())
		}
		if got, want := rec.Header().Get("Location"), "/script/"+escapedName+"/"+script.ID.String(); got != want {
			t.Errorf("POST %s Location = %q, want %q", tc.path, got, want)
		}
	}
}
