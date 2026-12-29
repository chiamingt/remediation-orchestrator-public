// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	neturl "net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// mcpIsolationTenantTOML is the minimal tenant config for MCP history tools:
// the history module backs node_history, and recidivism rides history.
// The node registry tools need no table: noderegistry loads on every tenant.
const mcpIsolationTenantTOML = `
[modules.history]
`

const mcpIsolationInitBody = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"integration-test","version":"0.0.0"}}}`

// mcpPost sends one MCP request to the env's real HTTP server, selecting the
// tenant via the query param the router resolves. Returns status, the minted
// or echoed session ID, and the raw body (SSE or JSON; assertions match on
// substrings so the framing does not matter).
func mcpPost(t *testing.T, env *TestEnvironment, tenantID, tenantHeaderUUID, sessionID, body string) (int, string, string) {
	t.Helper()
	// The MCP SDK's DNS-rebinding protection rejects wildcard listener hosts
	// (0.0.0.0 locally, [::] on CI runners) but accepts localhost forms, which
	// is also how real clients arrive. Swap the host, keep the port.
	base, err := neturl.Parse(env.ServerURL)
	if err != nil {
		t.Fatalf("parse server URL %q: %v", env.ServerURL, err)
	}
	_, port, err := net.SplitHostPort(base.Host)
	if err != nil {
		t.Fatalf("split server host %q: %v", base.Host, err)
	}
	base.Host = net.JoinHostPort("127.0.0.1", port)
	url := base.String() + "/api/v1/mcp"
	if tenantID != "" {
		url += "?tenant=" + tenantID
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatalf("build MCP request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if tenantHeaderUUID != "" {
		// The TS client's path: tenant selected via header, no query param.
		req.Header.Set("X-Tenant-UUID", tenantHeaderUUID)
	}
	if sessionID != "" {
		req.Header.Set("Mcp-Session-Id", sessionID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("MCP request: %v", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read MCP response: %v", err)
	}
	sid := resp.Header.Get("Mcp-Session-Id")
	if sid == "" {
		sid = sessionID
	}
	return resp.StatusCode, sid, string(respBody)
}

func mcpCallNodeHistory(t *testing.T, env *TestEnvironment, tenantID, tenantHeaderUUID, hostname string) string {
	t.Helper()
	status, session, body := mcpPost(t, env, tenantID, tenantHeaderUUID, "", mcpIsolationInitBody)
	if status != http.StatusOK || session == "" {
		t.Fatalf("initialize for tenant %q/%q: status = %d, session = %q, body = %s", tenantID, tenantHeaderUUID, status, session, body)
	}
	call := fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"node_history","arguments":{"identifier":%q,"identifier_type":"hostname"}}}`, hostname)
	status, _, body = mcpPost(t, env, tenantID, tenantHeaderUUID, session, call)
	if status != http.StatusOK {
		t.Fatalf("node_history for tenant %q/%q: status = %d, body = %s", tenantID, tenantHeaderUUID, status, body)
	}
	return body
}

func mcpToolsList(t *testing.T, env *TestEnvironment, tenantID string) string {
	t.Helper()
	status, session, body := mcpPost(t, env, tenantID, "", "", mcpIsolationInitBody)
	if status != http.StatusOK || session == "" {
		t.Fatalf("initialize for tenant %q: status = %d, session = %q, body = %s", tenantID, status, session, body)
	}
	status, _, body = mcpPost(t, env, tenantID, "", session, `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
	if status != http.StatusOK {
		t.Fatalf("tools/list for tenant %q: status = %d, body = %s", tenantID, status, body)
	}
	return body
}

// TestMCPTenantIsolation is the acceptance test for tenant-scoped MCP: two
// tenants seed history for the SAME hostname with distinct event markers, and
// each tenant's MCP call returns only its own rows. The cross-tenant absence
// checks are the negative controls: they fail if the per-tenant handler wiring
// regresses to a shared default-tenant server.
func TestMCPTenantIsolation(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	const hostname = "mcp-iso-node01"
	tenants := []struct {
		id     string
		marker string
		uuid   uuid.UUID
	}{
		// The markers are distinct history event types: the tool renders events
		// as "<time> - <event_type>", so the event type is what a response can
		// be asserted on.
		{id: "mcp-iso-a", marker: "DIAGNOSED"},
		{id: "mcp-iso-b", marker: "VALIDATION"},
	}
	for i := range tenants {
		tenants[i].uuid = registerScreentestTenant(t, env, tenants[i].id, mcpIsolationTenantTOML)
		if _, err := env.Pool.Exec(t.Context(),
			`INSERT INTO node_history (tenant_uuid, hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at)
			 VALUES ($1, $2, 'mcp-iso-wf', 'mcp-iso-run', $3::node_history_event_type, '{}', NOW(), NOW())`,
			tenants[i].uuid, hostname, tenants[i].marker); err != nil {
			t.Fatalf("seed history for %s: %v", tenants[i].id, err)
		}
	}

	bodyA := mcpCallNodeHistory(t, env, "mcp-iso-a", "", hostname)
	if !strings.Contains(bodyA, tenants[0].marker) {
		t.Errorf("tenant A response missing its own event %q: %s", tenants[0].marker, bodyA)
	}
	if strings.Contains(bodyA, tenants[1].marker) {
		t.Errorf("tenant A response leaked tenant B's event %q", tenants[1].marker)
	}

	bodyB := mcpCallNodeHistory(t, env, "mcp-iso-b", "", hostname)
	if !strings.Contains(bodyB, tenants[1].marker) {
		t.Errorf("tenant B response missing its own event %q: %s", tenants[1].marker, bodyB)
	}
	if strings.Contains(bodyB, tenants[0].marker) {
		t.Errorf("tenant B response leaked tenant A's event %q", tenants[0].marker)
	}

	// The TS client selects the tenant via X-Tenant-UUID with no query param;
	// the header path must isolate identically.
	bodyHeader := mcpCallNodeHistory(t, env, "", tenants[0].uuid.String(), hostname)
	if !strings.Contains(bodyHeader, tenants[0].marker) {
		t.Errorf("header-selected tenant A missing its own event %q: %s", tenants[0].marker, bodyHeader)
	}
	if strings.Contains(bodyHeader, tenants[1].marker) {
		t.Errorf("header-selected tenant A leaked tenant B's event %q", tenants[1].marker)
	}

	t.Run("registry lookup", func(t *testing.T) {
		const sharedID = "shared-registry-id"
		for _, tenant := range tenants {
			ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.uuid.String())
			seedRegistryNodeIDs(t, ctx, env, map[string]string{
				hostname:                tenant.id + "-node",
				tenant.id + "-hostname": sharedID,
			})
			// Both tenants reassigned machine-17 from the shared ID to their own node.
			if _, err := env.Pool.Exec(ctx, `
				INSERT INTO datacenter_node_identifiers (tenant_uuid, datacenter_node_id, system_name, system_node_id, updated_at, version)
				VALUES (@tenant, @previous, 'inventory', 'machine-17', NOW(), 0),
				       (@tenant, @previous, 'inventory', 'machine-18', NOW(), 1),
				       (@tenant, @current, 'inventory', 'machine-17', NOW(), 0)`,
				pgx.NamedArgs{"tenant": tenant.uuid, "previous": sharedID, "current": tenant.id + "-node"}); err != nil {
				t.Fatalf("seed registry identifiers for %s: %v", tenant.id, err)
			}
		}

		for _, tenant := range tenants {
			if body := mcpToolsList(t, env, tenant.id); !strings.Contains(body, `"node_registry_lookup"`) {
				t.Fatalf("tenant %s is missing node_registry_lookup: %s", tenant.id, body)
			}
			status, session, body := mcpPost(t, env, tenant.id, "", "", mcpIsolationInitBody)
			if status != http.StatusOK || session == "" {
				t.Fatalf("initialize for %s: status %d, body %s", tenant.id, status, body)
			}
			want := map[string]seededRegistryNode{
				tenant.id + "-node": {hostname: hostname, systemNodeID: "machine-17"},
				sharedID:            {hostname: tenant.id + "-hostname", systemNodeID: "machine-18", identifierVersion: 1},
			}
			for j, tc := range []struct {
				arguments, wantID string
			}{
				{fmt.Sprintf(`{"hostname":%q}`, hostname), tenant.id + "-node"},
				{fmt.Sprintf(`{"datacenter_node_id":%q}`, sharedID), sharedID},
				{`{"system_name":"inventory","system_node_id":"machine-17"}`, tenant.id + "-node"},
			} {
				request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"node_registry_lookup","arguments":%s}}`, j+2, tc.arguments)
				status, _, body := mcpPost(t, env, tenant.id, "", session, request)
				if status != http.StatusOK {
					t.Fatalf("%s lookup by %s: status %d, body %s", tenant.id, tc.arguments, status, body)
				}
				requireSeededRegistryRecord(t, body, tenant.uuid, tc.wantID, want[tc.wantID])
			}

			request := `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"node_registry_list","arguments":{}}}`
			listStatus, _, listBody := mcpPost(t, env, tenant.id, "", session, request)
			if listStatus != http.StatusOK {
				t.Fatalf("%s list: status %d, body %s", tenant.id, listStatus, listBody)
			}
			requireSeededRegistryPage(t, listBody, tenant.uuid, want)
		}
	})
}

// A request naming no tenant resolves the default tenant at the boundary (the
// documented missing-tenant convention). The assertion is on the tool list,
// not just a 200: the default tenant's config has no history module, so its
// server must not advertise node_history, while a tenant configured with the
// module must. That distinguishes "reached the default tenant's server" from
// "reached any MCP handler".
func TestMCPNoTenantServesDefaultTenant(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	registerScreentestTenant(t, env, "mcp-default-check", mcpIsolationTenantTOML)

	bare := mcpToolsList(t, env, "")
	if strings.Contains(bare, `"node_history"`) {
		t.Errorf("bare request advertised node_history; the default tenant has no history module: %s", bare)
	}

	withHistory := mcpToolsList(t, env, "mcp-default-check")
	if !strings.Contains(withHistory, `"node_history"`) {
		t.Errorf("tenant with the history module did not advertise node_history: %s", withHistory)
	}
}
