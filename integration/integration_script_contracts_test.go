// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestScriptTransportAndRuntimeContracts(t *testing.T) {
	t.Parallel()
	const source = `
def identity(value):
    """Run the workflow.

    Args:
        value: string, caller nonce
    Returns:
        dict: scoped identity and caller nonce
    """
    return {"value": value, "tenant_id": tenant_id(), "tenant_uuid": tenant_uuid(), "digest": sha256(value)}
register_workflow(identity)
def sleeping(duration):
    """Run the workflow.

    Args:
        duration: string, wait duration
    Returns:
        bool: completed
    """
    sleep(duration)
    return True
register_workflow(sleeping)
def numeric(count):
    """Return the typed integer.

    Args:
        count: int, integer input

    Returns:
        int: integer result
    """
    return count
register_workflow(numeric)
`
	env := NewTestEnvironment(t, WithScript("contracts.star", source))
	request := func(t *testing.T, method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, env.ServerURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		content, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, string(content)
	}
	t.Run("nonce_and_tenant_identity", func(t *testing.T) {
		value := uuid.NewString()
		wf, err := env.StartWorkflow("contracts.star", "identity", map[string]any{"value": value}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := wf.Get(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		var result struct {
			Value      string
			TenantID   string `json:"tenant_id"`
			TenantUUID string `json:"tenant_uuid"`
			Digest     string
		}
		if err := env.QueryWorkflow(wf.GetID(), wf.GetRunID(), "identity", &result); err != nil {
			t.Fatal(err)
		}
		if result.Value != value || result.TenantID != tenant.DefaultTenantID || result.TenantUUID != tenant.DefaultTenantUUID.String() || result.Digest != fmt.Sprintf("v1_sha256-%x", sha256.Sum256([]byte(value))) {
			t.Fatalf("identity: %+v", result)
		}
		for _, id := range []string{"", "missing-" + uuid.NewString(), wf.GetID()} {
			var data bytes.Buffer
			form := multipart.NewWriter(&data)
			if err := form.WriteField("workflow_id", id); err != nil {
				t.Fatal(err)
			}
			if err := form.WriteField("reason", "native contract refusal"); err != nil {
				t.Fatal(err)
			}
			if err := form.Close(); err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, env.ServerURL+"/api/v1/workflow/cancel", &data)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", form.FormDataContentType())
			answer, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			content, err := io.ReadAll(answer.Body)
			answer.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if id == wf.GetID() {
				// Temporal cancellation of a closed run is idempotently accepted;
				// accepting the request must not alter its completed outcome.
				if answer.StatusCode != 200 {
					t.Fatalf("idempotent cancellation: HTTP %d %s", answer.StatusCode, content)
				}
			} else if answer.StatusCode < 400 || (id == "" && (answer.StatusCode != 400 || !strings.Contains(string(content), "workflow_id is required"))) || strings.Contains(string(content), `"status":"cancelled"`) {
				t.Fatalf("cancel refusal: HTTP %d %s", answer.StatusCode, content)
			}
		}
		code, body := request(t, http.MethodGet, "/api/v1/script/contracts.star/workflow/status?workflow_id="+wf.GetID(), "")
		var state struct{ Status string }
		if err := json.Unmarshal([]byte(body), &state); err != nil || code != 200 || !strings.HasSuffix(state.Status, "COMPLETED") {
			t.Fatalf("cancel changed completed workflow: HTTP %d %s %v", code, body, err)
		}
	})
	t.Run("sleep_has_real_duration", func(t *testing.T) {
		started := time.Now()
		wf, err := env.StartWorkflow("contracts.star", "sleeping", map[string]any{"duration": "5s"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := wf.Get(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(started); elapsed < 5*time.Second {
			t.Fatalf("sleep completed early: %v", elapsed)
		}
	})
	t.Run("invalid_start_does_not_return_execution", func(t *testing.T) {
		for _, input := range []struct{ fn, body, text string }{
			{"missing", "{}", ""},
			{"identity", "not json", ""},
			{"numeric", `{"count":null}`, "argument count must be int, got null"},
			{"numeric", `{"count":"abc"}`, "failed to create args for workflow"},
			{"numeric", `{}`, "failed to create args for workflow"},
		} {
			code, body := request(t, http.MethodPost, "/api/v1/script/contracts.star/"+input.fn, input.body)
			if code < 400 || !strings.Contains(body, input.text) || strings.Contains(body, `"workflow_id"`) {
				t.Errorf("invalid %s: HTTP %d %s", input.fn, code, body)
			}
		}
	})
	t.Run("upload_read_versions_and_refusals", func(t *testing.T) {
		const name = "version_contract.star"
		input := "def helper():\n    return True\n"
		code, body := request(t, http.MethodPost, "/api/v1/script/"+name, input)
		if code != 200 {
			t.Fatalf("upload: HTTP %d %s", code, body)
		}
		code, body = request(t, http.MethodGet, "/api/v1/script/"+name, "")
		var current struct{ Contents string }
		if err := json.Unmarshal([]byte(body), &current); err != nil || code != 200 || current.Contents != input {
			t.Fatalf("read: HTTP %d %s %v", code, body, err)
		}
		code, body = request(t, http.MethodGet, "/api/v1/scripts", "")
		if code != 200 || !strings.Contains(body, name) {
			t.Fatalf("listing: HTTP %d %s", code, body)
		}
		code, body = request(t, http.MethodPost, "/api/v1/script/"+name, input)
		if code != 400 || !strings.Contains(body, "identical") {
			t.Fatalf("identical upload: HTTP %d %s", code, body)
		}
		code, body = request(t, http.MethodPost, "/api/v1/script/"+name, input+"# changed\n")
		if code != 200 {
			t.Fatalf("second version: HTTP %d %s", code, body)
		}
		code, body = request(t, http.MethodGet, "/api/v1/scripts/"+name+"/versions", "")
		var versions []struct {
			ID             string
			ContentsSHA256 string `json:"contents_sha256"`
			CreatedBy      string `json:"created_by"`
		}
		if err := json.Unmarshal([]byte(body), &versions); err != nil || code != 200 || len(versions) != 2 {
			t.Fatalf("versions: HTTP %d %s %v", code, body, err)
		}
		if versions[0].ID == versions[1].ID || versions[0].ContentsSHA256 == versions[1].ContentsSHA256 || versions[0].CreatedBy == "" || versions[1].CreatedBy == "" {
			t.Fatalf("version identities: %+v", versions)
		}
		found := false
		for _, version := range versions {
			if version.ContentsSHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(input))) {
				continue
			}
			found = true
			code, body = request(t, http.MethodGet, "/api/v1/script/version/by-id/"+version.ID, "")
			if err := json.Unmarshal([]byte(body), &current); err != nil || code != 200 || current.Contents != input {
				t.Fatalf("historical source changed: HTTP %d %s %v", code, body, err)
			}
		}
		if !found {
			t.Fatal("original version hash is absent")
		}
		for _, bad := range []struct{ name, source, text string }{
			{"syntax_contract.star", "def broken(:", ""},
			{"empty_contract.star", "", "must provide starlark script as body"},
			{"dangling_contract.star", "load(\"absent_contract.star\", \"helper\")\n", "depends on missing script"},
		} {
			code, body = request(t, http.MethodPost, "/api/v1/script/"+bad.name, bad.source)
			if code != 400 || strings.TrimSpace(body) == "" || !strings.Contains(body, bad.text) {
				t.Errorf("invalid upload: HTTP %d %s", code, body)
			}
			code, body = request(t, http.MethodGet, "/api/v1/script/"+bad.name, "")
			if code != 404 {
				t.Errorf("invalid script persisted: HTTP %d %s", code, body)
			}
		}
		code, body = request(t, http.MethodDelete, "/api/v1/script/absent_contract.star", "")
		if code != 404 || !strings.Contains(body, "script not found") {
			t.Fatalf("unknown delete: HTTP %d %s", code, body)
		}
	})
	t.Run("delete_archives_all_versions_and_is_idempotent", func(t *testing.T) {
		const name = "delete_contract.star"
		for _, source := range []string{"def helper():\n    return 1\n", "def helper():\n    return 2\n"} {
			code, body := request(t, http.MethodPost, "/api/v1/script/"+name, source)
			if code != http.StatusOK {
				t.Fatalf("upload: HTTP %d %s", code, body)
			}
		}
		for attempt := range 2 {
			code, body := request(t, http.MethodDelete, "/api/v1/script/"+name, "")
			if code != http.StatusNoContent || body != "" {
				t.Fatalf("delete attempt %d: HTTP %d %q", attempt+1, code, body)
			}
			code, body = request(t, http.MethodGet, "/api/v1/script/"+name, "")
			if code != http.StatusNotFound {
				t.Fatalf("read archived script: HTTP %d %s", code, body)
			}
			code, body = request(t, http.MethodGet, "/api/v1/scripts", "")
			if code != http.StatusOK || strings.Contains(body, name) {
				t.Fatalf("archived script remains listed: HTTP %d %s", code, body)
			}
		}
	})
	t.Run("oversized_body_creates_no_execution", func(t *testing.T) {
		body, _ := json.Marshal(map[string]string{"value": strings.Repeat("x", 1100000)})
		code, answer := request(t, http.MethodPost, "/api/v1/script/contracts.star/identity", string(body))
		if code != 413 || !strings.Contains(answer, "request body exceeds 1048576 bytes") || strings.Contains(answer, `"workflow_id"`) {
			t.Fatalf("oversized body: HTTP %d %s", code, answer)
		}
	})
}

// runSelectionClient pauses the HTTP request after Temporal selects a run.
// The transition uses the underlying client, so only handler calls are counted.
type runSelectionClient struct {
	client.Client
	afterDescribe                      func()
	describes, queries                 int
	describeID, selector, describedRun string
	queryID, queryRun, queryType       string
}

func (c *runSelectionClient) DescribeWorkflowExecution(ctx context.Context, id, run string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describes++
	c.describeID, c.selector = id, run
	desc, err := c.Client.DescribeWorkflowExecution(ctx, id, run)
	if err == nil {
		c.describedRun = desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
		if c.describes == 1 && c.afterDescribe != nil {
			c.afterDescribe()
		}
	}
	return desc, err
}

func (c *runSelectionClient) QueryWorkflow(ctx context.Context, id, run, queryType string, args ...any) (converter.EncodedValue, error) {
	c.queries++
	c.queryID, c.queryRun, c.queryType = id, run, queryType
	return c.Client.QueryWorkflow(ctx, id, run, queryType, args...)
}

const (
	runSelectionWorkflow = "run-selection"
	runSelectionQuery    = "current_run:" + scriptrt.WorkFlowQueryName
)

func TestWorkflowQueryPinsDescribedRun(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, WithMockDB(), WithSetupEnvBeforeWorkerStartHook(func(env *TestEnvironment) error {
		env.TemporalWorker.RegisterWorkflow(runSelectionWorkflow, func(ctx workflow.Context, action string) error {
			if err := workflow.SetQueryHandler(ctx, runSelectionQuery, func() (string, error) {
				return workflow.GetInfo(ctx).WorkflowExecution.RunID, nil
			}); err != nil {
				return err
			}
			switch action {
			case "continue":
				workflow.GetSignalChannel(ctx, "advance").Receive(ctx, nil)
				return workflow.NewContinueAsNewError(ctx, runSelectionWorkflow, "wait")
			case "wait":
				return workflow.Sleep(ctx, time.Hour)
			default:
				return nil
			}
		})
		return nil
	}))
	for _, transition := range []string{"reuse", "continue"} {
		for _, explicit := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/explicit=%t", transition, explicit), func(t *testing.T) {
				testQueryRunTransition(t, env, transition, explicit)
			})
		}
	}
}

func testQueryRunTransition(t *testing.T, env *TestEnvironment, transition string, explicit bool) {
	tc := env.TemporalService.GetClient()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	id := uuid.NewString()
	start := func(action string) client.WorkflowRun {
		t.Helper()
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskQueue: env.TemporalWorker.TaskQueue(),
			WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		}, runSelectionWorkflow, action)
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	first := start(transition)
	firstID := first.GetRunID()
	if firstID == "" {
		t.Fatal("missing initial run ID")
	}
	status := "WORKFLOW_EXECUTION_STATUS_RUNNING"
	if transition == "reuse" {
		if err := first.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		status = "WORKFLOW_EXECUTION_STATUS_COMPLETED"
	}

	var next client.WorkflowRun
	advance := func() {
		if transition == "reuse" {
			next = start("wait")
		} else {
			if err := tc.SignalWorkflow(ctx, id, firstID, "advance", nil); err != nil {
				t.Fatal(err)
			}
			history := tc.GetWorkflowHistory(ctx, id, firstID, true, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
			if !history.HasNext() {
				t.Fatal("missing close event")
			}
			event, err := history.Next()
			if err != nil {
				t.Fatal(err)
			}
			nextID := event.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
			if nextID == "" {
				t.Fatalf("expected Continue-As-New, got %v", event.GetEventType())
			}
			next = tc.GetWorkflow(ctx, id, nextID)
		}
		if next.GetRunID() == "" || next.GetRunID() == firstID {
			t.Fatal("expected a distinct successor run")
		}
		if err := temporaltest.WaitForTimerStarted(ctx, tc, next); err != nil {
			t.Fatal(err)
		}
	}
	check := func(selector, wantRun, wantStatus string, afterDescribe func()) {
		t.Helper()
		observer := &runSelectionClient{Client: tc, afterDescribe: afterDescribe}
		path := "/api/v1/script/contracts.star/current_run/workflow/query?workflow_id=" + id
		if selector != "" {
			path += "&run_id=" + selector
		}
		req := httptest.NewRequestWithContext(temporalutil.WithClient(ctx, observer), http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		env.MaestroMux.ServeHTTP(rec, req)
		var got struct {
			WorkflowID  string `json:"workflow_id"`
			RunID       string `json:"run_id"`
			QueryResult string `json:"queryResult"`
			Status      string `json:"status"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("HTTP %d %s: %v", rec.Code, rec.Body, err)
		}
		if observer.describes != 1 || observer.describeID != id || observer.selector != selector || observer.describedRun != wantRun {
			t.Fatalf("Describe calls=%d workflow=%q selector=%q run=%q, want one for %q selector=%q resolving to %q", observer.describes, observer.describeID, observer.selector, observer.describedRun, id, selector, wantRun)
		}
		if observer.queries != 1 || observer.queryID != id || observer.queryRun != wantRun || observer.queryType != runSelectionQuery ||
			got.WorkflowID != id || got.RunID != wantRun || got.Status != wantStatus || got.QueryResult != wantRun {
			t.Errorf("described %s/%s (%s), Query calls=%d workflow=%q run=%q type=%q, response=%s", id, wantRun, wantStatus, observer.queries, observer.queryID, observer.queryRun, observer.queryType, rec.Body)
		}
	}
	selector := ""
	if explicit {
		selector = firstID
	}
	check(selector, firstID, status, advance)
	nextID := next.GetRunID()
	defer func() {
		if err := tc.CancelWorkflow(ctx, id, nextID); err != nil {
			t.Errorf("cancel successor: %v", err)
		}
	}()
	check("", nextID, "WORKFLOW_EXECUTION_STATUS_RUNNING", nil)
	check(nextID, nextID, "WORKFLOW_EXECUTION_STATUS_RUNNING", nil)
	if transition == "continue" {
		status = "WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW"
	}
	check(firstID, firstID, status, nil)
}
