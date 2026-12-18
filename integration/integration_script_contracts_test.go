// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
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
	const runningWorkflow = "running-query-contract"
	env := NewTestEnvironment(t, WithScript("contracts.star", source), WithSetupEnvBeforeWorkerStartHook(func(env *TestEnvironment) error {
		// Use a native handler so the query can run while the workflow is asleep.
		env.TemporalWorker.RegisterWorkflow(runningWorkflow, func(ctx workflow.Context) error {
			if err := workflow.SetQueryHandler(ctx, "current_run:"+scriptrt.WorkFlowQueryName, func() (string, error) {
				return workflow.GetInfo(ctx).WorkflowExecution.RunID, nil
			}); err != nil {
				return err
			}
			return workflow.Sleep(ctx, time.Hour)
		})
		return nil
	}))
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
		for _, path := range []string{"workflow/status", "identity/workflow/query"} {
			code, body := request(t, http.MethodGet, "/api/v1/script/contracts.star/"+path+"?workflow_id="+wf.GetID(), "")
			var state struct {
				Status string
				RunID  string `json:"run_id"`
			}
			if err := json.Unmarshal([]byte(body), &state); err != nil || code != http.StatusOK || !strings.HasSuffix(state.Status, "COMPLETED") || state.RunID != wf.GetRunID() {
				t.Errorf("%s: expected completed run %q, got HTTP %d %s %v", path, wf.GetRunID(), code, body, err)
			}
		}
	})
	t.Run("running_workflow_run_id", func(t *testing.T) {
		tc := env.TemporalService.GetClient()
		wf, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
			ID: uuid.NewString(), TaskQueue: env.TemporalWorker.TaskQueue(),
		}, runningWorkflow)
		if err != nil {
			t.Fatal(err)
		}
		runID := wf.GetRunID()
		if runID == "" {
			t.Fatal("Temporal returned an empty run ID")
		}
		defer func() {
			if err := tc.CancelWorkflow(t.Context(), wf.GetID(), runID); err != nil {
				t.Errorf("cancel running workflow: %v", err)
			}
		}()
		if err := temporaltest.WaitForTimerStarted(t.Context(), tc, wf); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"workflow/status", "current_run/workflow/query"} {
			for _, suffix := range []string{"", "&run_id=" + runID} {
				code, body := request(t, http.MethodGet, "/api/v1/script/contracts.star/"+path+"?workflow_id="+wf.GetID()+suffix, "")
				var state struct {
					Status      string
					RunID       string `json:"run_id"`
					QueryResult string `json:"queryResult"`
				}
				if err := json.Unmarshal([]byte(body), &state); err != nil || code != http.StatusOK || state.Status != "WORKFLOW_EXECUTION_STATUS_RUNNING" || state.RunID != runID {
					t.Fatalf("%s%s: expected running run %q, got HTTP %d %s %v", path, suffix, runID, code, body, err)
				}
				if strings.HasSuffix(path, "/query") && state.QueryResult != runID {
					t.Errorf("query result = %q, want %q", state.QueryResult, runID)
				}
			}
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
	t.Run("batch_syntax_failure_is_atomic", func(t *testing.T) {
		payload, _ := json.Marshal(map[string]any{"scripts": []map[string]string{
			{"name": "atomic_valid.star", "content": "def helper():\n    return True\n"},
			{"name": "atomic_invalid.star", "content": "def broken(:"},
		}})
		code, body := request(t, http.MethodPost, "/api/v1/script/batch", string(payload))
		if code != 400 || !strings.Contains(body, "atomic_invalid.star") {
			t.Fatalf("invalid batch: HTTP %d %s", code, body)
		}
		for _, name := range []string{"atomic_valid.star", "atomic_invalid.star"} {
			code, body = request(t, http.MethodGet, "/api/v1/script/"+name, "")
			if code != 404 {
				t.Fatalf("rejected batch persisted %s: HTTP %d %s", name, code, body)
			}
		}
	})
}
