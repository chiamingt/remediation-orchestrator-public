// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

// mcpSessionIDHeader is the header set by the server after initialize; client must echo it on subsequent requests.
const mcpSessionIDHeader = "Mcp-Session-Id"

// expectedMCPToolNames is the single source of truth for which tools the MCP server exposes.
// When adding a new tool (in server.go), add its name here so both tools/list tests stay in sync.
var expectedMCPToolNames = []string{
	"node_history",
	"node_history_batch",
	"node_registry_list",
	"node_registry_lookup",
	"node_status",
	"recidivist_check",
	"recidivist_check_batch",
	"validation_artifact_download_url",
	"validation_artifacts",
	"validation_metrics_catalog",
	"validation_metrics_data",
	"validation_node_group_run",
	"validation_node_groups",
	"validation_run_failures",
	"validation_run_summaries",
	"validation_runs",
	"validation_test_results",
	"workflow_timeline",
}

// streamableHTTPInit sends an MCP initialize request and returns the session ID from the response.
// Streamable HTTP requires initialize first; subsequent requests must include Mcp-Session-Id.
func streamableHTTPInit(t *testing.T, handler http.Handler) string {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"0.0.0"}}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("initialize: status = %d, body = %s", rec.Code, rec.Body.String())
	}
	sessionID := rec.Header().Get(mcpSessionIDHeader)
	if sessionID == "" {
		t.Fatalf("initialize: missing %s header", mcpSessionIDHeader)
	}
	return sessionID
}

// parseStreamableHTTPResponse extracts JSON from the response body.
// Streamable HTTP may return SSE (event: / data: lines) or raw JSON.
func parseStreamableHTTPResponse(body []byte) ([]byte, error) {
	raw := bytes.TrimSpace(body)
	if len(raw) == 0 {
		return nil, errors.New("empty response body")
	}
	// If it looks like SSE, take the first "data:" line.
	if bytes.HasPrefix(raw, []byte("event:")) || bytes.HasPrefix(raw, []byte("data:")) {
		scanner := bufio.NewScanner(bytes.NewReader(body))
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data:") {
				data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if data == "" || data == "[DONE]" {
					continue
				}
				return []byte(data), nil
			}
		}
		return nil, errors.New("no data line in SSE response")
	}
	return body, nil
}

// Tools register only when their backend exists, so this handler has all backends.
func newStreamableHTTPHandlerWithAllBackends() http.Handler {
	return NewStreamableHTTPHandlerWithOptions(
		WithRecidivismChecker(&mockRecidivismChecker{}),
		WithNodeHistoryAdapter(&mockNodeHistoryAdapter{}),
		WithNodeEventQuerier(&mockHistoryQueryProvider{}),
		func(o *serverOptions) { o.nodeRegistry = &recordingNodeRegistry{} },
		WithValidationReader(&mockValidationReader{}),
		WithWorkflowAnalyzer(&mockWorkflowAnalyzer{}),
	)
}

func TestStreamableHTTPHandler_ToolsList(t *testing.T) {
	handler := newStreamableHTTPHandlerWithAllBackends()
	sessionID := streamableHTTPInit(t, handler)

	body := `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionIDHeader, sessionID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("tools/list: status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		return
	}
	respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	var out struct {
		Result *struct {
			Tools []struct {
				Name        string                 `json:"name"`
				Description string                 `json:"description"`
				InputSchema map[string]interface{} `json:"inputSchema"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Result == nil {
		t.Fatal("tools/list: result is nil")
	}
	if len(out.Result.Tools) != len(expectedMCPToolNames) {
		t.Errorf("tools/list: got %d tools, want %d", len(out.Result.Tools), len(expectedMCPToolNames))
	}
	gotNames := make(map[string]bool)
	for _, tool := range out.Result.Tools {
		gotNames[tool.Name] = true
		if tool.Name == "node_registry_lookup" {
			if !strings.Contains(tool.Description, "the pair system_name and system_node_id") {
				t.Errorf("registry lookup description omits the system identifier pair: %q", tool.Description)
			}
			props, ok := tool.InputSchema["properties"].(map[string]any)
			descriptions := map[string]string{
				"hostname":           "Hostname to look up. Supply exactly one identifier.",
				"datacenter_node_id": "Datacenter node ID to look up. Supply exactly one identifier.",
				"system_name":        "Name of the system that assigned the ID. Requires system_node_id.",
				"system_node_id":     "Latest node ID in that system. Requires system_name.",
			}
			if !ok || len(props) != len(descriptions) {
				t.Errorf("registry lookup properties = %v, want %d properties", props, len(descriptions))
			}
			for name, want := range descriptions {
				if prop, _ := props[name].(map[string]any); prop["description"] != want {
					t.Errorf("registry lookup %s description = %v, want %q", name, prop["description"], want)
				}
			}
		}
	}
	for _, name := range expectedMCPToolNames {
		if !gotNames[name] {
			t.Errorf("tools/list: missing expected tool %q", name)
		}
	}
	for i, tool := range out.Result.Tools {
		if tool.InputSchema == nil {
			t.Errorf("tools/list: tool %q (index %d) has nil inputSchema", tool.Name, i)
		}
	}
}

// TestStreamableHTTPHandler_ToolsList_NodeRegistryBackend verifies that
// node_registry_lookup is advertised when its own backend is set, and not when
// only another tool's backend is.
func TestStreamableHTTPHandler_ToolsList_NodeRegistryBackend(t *testing.T) {
	for _, tt := range []struct {
		name         string
		opt          ServerOption
		want, absent string
	}{
		{"registry only", func(o *serverOptions) { o.nodeRegistry = &recordingNodeRegistry{} }, "node_registry_lookup", "node_history"},
		{"history only", WithNodeHistoryAdapter(&mockNodeHistoryAdapter{}), "node_history", "node_registry_lookup"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler := NewStreamableHTTPHandlerWithOptions(tt.opt)
			sessionID := streamableHTTPInit(t, handler)

			body := `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, mcpRequestAs(t, "", body, sessionID))
			if rec.Code != http.StatusOK {
				t.Fatalf("tools/list: status = %d, body = %s", rec.Code, rec.Body.String())
			}
			data, err := parseStreamableHTTPResponse(rec.Body.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			var response struct {
				Result struct {
					Tools []struct {
						Name string `json:"name"`
					} `json:"tools"`
				} `json:"result"`
			}
			if err := json.Unmarshal(data, &response); err != nil {
				t.Fatalf("decode tools/list: %v", err)
			}
			names := make(map[string]bool)
			for _, tool := range response.Result.Tools {
				names[tool.Name] = true
			}
			if !names[tt.want] || names[tt.absent] {
				t.Errorf("tools/list names = %v, want %q present and %q absent", names, tt.want, tt.absent)
			}
		})
	}
}

func TestNodeRegistryModuleReplacesOption(t *testing.T) {
	module := &noderegistry.Module{}
	option := &recordingNodeRegistry{}
	reg := moduleRegistryStub{modules: map[string]any{
		moduleNameNodeRegistry: module,
	}}

	got := getNodeRegistryValue(reg, option)
	if got == nodeRegistryReader(option) || got != nodeRegistryReader(module) {
		t.Fatalf("backend = %T, want the noderegistry module instead of the option", got)
	}
}

func TestNodeRegistryWrongModuleTypeKeepsOption(t *testing.T) {
	option := &recordingNodeRegistry{}
	reg := moduleRegistryStub{modules: map[string]any{
		moduleNameNodeRegistry: &history.Module{},
	}}

	got := getNodeRegistryValue(reg, option)
	if got != nodeRegistryReader(option) {
		t.Fatalf("backend = %v (%T), want the option", got, got)
	}
}

type moduleRegistryStub struct {
	modules map[string]any
}

func (s moduleRegistryStub) GetModule(name string) (any, bool) {
	mod, ok := s.modules[name]
	return mod, ok
}

// TestNewMcpServer_WithNilRegistry_RegisterRoutes verifies that NewMcpServer(nil) and RegisterRoutes produce a server that serves MCP, and that with no module registry the tool list is empty: tools register only when their backend exists.
func TestNewMcpServer_WithNilRegistry_RegisterRoutes(t *testing.T) {
	httpMux := http.NewServeMux()
	mux := authz.NewAuthorizedMux(router.WithRouteTags(httpMux), nil)
	s := NewMcpServer(nil)
	s.RegisterRoutes(mux)

	sessionID := streamableHTTPInitWithHandler(t, httpMux)

	body := `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionIDHeader, sessionID)
	rec := httptest.NewRecorder()
	httpMux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("tools/list: status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		return
	}
	respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	var out struct {
		Result *struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Result == nil {
		t.Fatal("tools/list: result is nil")
	}
	if len(out.Result.Tools) != 0 {
		names := make([]string, 0, len(out.Result.Tools))
		for _, tool := range out.Result.Tools {
			names = append(names, tool.Name)
		}
		t.Errorf("tools/list with no backends: got %v, want none (tools must not be advertised without a backend)", names)
	}
}

// streamableHTTPInitWithHandler sends MCP initialize to the given handler (e.g. http.ServeMux) and returns the session ID.
func streamableHTTPInitWithHandler(t *testing.T, handler http.Handler) string {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"0.0.0"}}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("initialize: status = %d, body = %s", rec.Code, rec.Body.String())
	}
	sessionID := rec.Header().Get(mcpSessionIDHeader)
	if sessionID == "" {
		t.Fatalf("initialize: missing %s header", mcpSessionIDHeader)
	}
	return sessionID
}

func TestStreamableHTTPHandler_ToolsCall_MissingIdentifier(t *testing.T) {
	handler := NewStreamableHTTPHandler()
	sessionID := streamableHTTPInit(t, handler)

	body := `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"recidivist_check","arguments":{}}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionIDHeader, sessionID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	// SDK may return 400 for invalid params or 200 with result.isError
	if rec.Code != http.StatusOK && rec.Code != http.StatusBadRequest {
		t.Errorf("tools/call missing identifier: status = %d, want 200 or 400", rec.Code)
		return
	}
	if rec.Code == http.StatusBadRequest {
		return // 400 is acceptable for missing required param
	}
	// 200: accept any valid JSON response (SDK may use result.content, result.isError, or other shape)
	respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(respBody, &raw); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	// Any valid JSON-RPC-like response is acceptable
	if len(raw) == 0 {
		t.Errorf("tools/call missing identifier: empty JSON object")
	}
}

// The SDK gives a handler nil params for null arguments when no property is required.
func TestStreamableHTTPHandler_ToolsCall_NullArguments(t *testing.T) {
	handler := newStreamableHTTPHandlerWithAllBackends()
	sessionID := streamableHTTPInit(t, handler)

	for i, name := range expectedMCPToolNames {
		t.Run(name, func(t *testing.T) {
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":%q,"arguments":null}}`, i+2, name)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set(mcpSessionIDHeader, sessionID)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
			if err != nil {
				t.Fatalf("parse response: %v", err)
			}
			var out struct {
				Result json.RawMessage `json:"result"`
				Error  json.RawMessage `json:"error"`
			}
			if err := json.Unmarshal(respBody, &out); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if out.Result == nil && out.Error == nil {
				t.Errorf("response has no result and no error: %s", respBody)
			}
		})
	}
}

func TestStreamableHTTPHandler_ToolsCall_NodeHistory(t *testing.T) {
	t.Run("no adapter leaves the tool unregistered", func(t *testing.T) {
		handler := NewStreamableHTTPHandler()
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"node_history","arguments":{"identifier":"dgx-a100-001"}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		// Unbacked tools are not registered, so the SDK reports them unknown;
		// the not-configured error remains only as the handlers' internal guard.
		if !bytes.Contains(respBody, []byte("unknown tool")) {
			t.Errorf("response should report the tool as unknown, got: %s", string(respBody))
		}
	})

	t.Run("with mock adapter returns success", func(t *testing.T) {
		mock := &mockNodeHistoryAdapter{}
		handler := NewStreamableHTTPHandlerWithOptions(WithNodeHistoryAdapter(mock))
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"node_history","arguments":{"identifier":"dgx-a100-001"}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		var out struct {
			Result *struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(respBody, &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if out.Result == nil || len(out.Result.Content) == 0 {
			t.Fatal("expected result.content with text")
		}
		var data struct {
			HostName     string `json:"host_name"`
			CurrentState string `json:"current_state"`
		}
		if err := json.Unmarshal([]byte(out.Result.Content[0].Text), &data); err != nil {
			t.Fatalf("decode node_history result: %v", err)
		}
		if data.HostName != "dgx-a100-001" {
			t.Errorf("host_name = %q, want dgx-a100-001", data.HostName)
		}
		if data.CurrentState != "HEALTHY" {
			t.Errorf("current_state = %q, want HEALTHY", data.CurrentState)
		}
	})
}

func TestStreamableHTTPHandler_ToolsCall_NodeHistoryBatch(t *testing.T) {
	t.Run("no adapter leaves the tool unregistered", func(t *testing.T) {
		handler := NewStreamableHTTPHandler()
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"node_history_batch","arguments":{"identifiers":["node-001","node-002"]}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		// Unbacked tools are not registered, so the SDK reports them unknown;
		// the not-configured error remains only as the handlers' internal guard.
		if !bytes.Contains(respBody, []byte("unknown tool")) {
			t.Errorf("response should report the tool as unknown, got: %s", string(respBody))
		}
	})

	t.Run("with mock adapter returns success", func(t *testing.T) {
		mock := &mockNodeHistoryAdapter{}
		handler := NewStreamableHTTPHandlerWithOptions(WithNodeHistoryAdapter(mock))
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"node_history_batch","arguments":{"identifiers":["node-001","node-002"]}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		var out struct {
			Result *struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(respBody, &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if out.Result == nil || len(out.Result.Content) == 0 {
			t.Fatal("expected result.content with text")
		}
		var data struct {
			Results []struct {
				Identifier string `json:"identifier"`
				Data       struct {
					HostName string `json:"host_name"`
				} `json:"data"`
			} `json:"results"`
		}
		if err := json.Unmarshal([]byte(out.Result.Content[0].Text), &data); err != nil {
			t.Fatalf("decode node_history_batch result: %v", err)
		}
		if len(data.Results) < 2 {
			t.Errorf("len(results) = %d, want at least 2", len(data.Results))
		}
		if len(data.Results) > 0 && data.Results[0].Data.HostName != "node-001" {
			t.Errorf("results[0].data.host_name = %q, want node-001", data.Results[0].Data.HostName)
		}
		if len(data.Results) > 1 && data.Results[1].Data.HostName != "node-002" {
			t.Errorf("results[1].data.host_name = %q, want node-002", data.Results[1].Data.HostName)
		}
	})
}
