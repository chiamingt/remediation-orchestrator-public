// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"encoding/json"
	"errors"
	"net/url"
	"reflect"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestNodeRegistryList(t *testing.T) {
	const tenantID = "00000000-0000-4000-8000-000000000017"
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantID)
	want := noderegistry.NodesPage{
		Data: []*noderegistry.DatacenterNode{
			{DatacenterNodeID: "serial-17", Hostname: "worker-17", Sync: noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent}},
		},
		TotalCount: 3,
		Page:       2,
		PageSize:   1,
		HasMore:    true,
	}

	tests := []struct {
		name      string
		params    *nodeRegistryListParams
		wantQuery url.Values
	}{
		{name: "no arguments", params: nil, wantQuery: url.Values{}},
		{
			name: "sends only the set filters",
			params: &nodeRegistryListParams{
				Hostname:         []string{"worker-17", "worker-18"},
				DatacenterNodeID: []string{"serial-17"},
				SystemName:       "slurm",
				SystemNodeID:     []string{"worker-17"},
				Tags:             []string{"gpu", "rack-7"},
				Categories:       []string{"compute"},
				SyncStatus:       "any",
				Page:             intPtr(2),
				PageSize:         intPtr(1),
			},
			wantQuery: url.Values{
				"hostname":           {"worker-17,worker-18"},
				"datacenter_node_id": {"serial-17"},
				"system_name":        {"slurm"},
				"system_node_id":     {"worker-17"},
				"tags":               {"gpu,rack-7"},
				"categories":         {"compute"},
				"sync_status":        {"any"},
				"page":               {"2"},
				"page_size":          {"1"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			registry := &recordingNodeRegistry{page: want}
			result, _, err := handleNodeRegistryList(registry)(ctx, nil, tt.params)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(registry.queries, []url.Values{tt.wantQuery}) {
				t.Fatalf("queries = %v, want %v", registry.queries, tt.wantQuery)
			}
			if got := tenantcontext.ResolveUUIDFromContext(registry.ctx); got == nil || got.String() != tenantID {
				t.Fatalf("list tenant = %v, want %s", got, tenantID)
			}
			if result == nil || len(result.Content) != 1 {
				t.Fatalf("expected one result item, got %+v", result)
			}
			payload, ok := result.Content[0].(*mcp.TextContent)
			if !ok {
				t.Fatalf("content type = %T, want *mcp.TextContent", result.Content[0])
			}
			var got noderegistry.NodesPage
			if err := json.Unmarshal([]byte(payload.Text), &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("returned page = %+v, want %+v", got, want)
			}
		})
	}
}

func TestNodeRegistryListRejectsInvalidListParams(t *testing.T) {
	tests := []struct {
		name     string
		hostname []string
		wantErr  string
	}{
		{
			name:     "comma in item",
			hostname: []string{"a,b"},
			wantErr:  `hostname item "a,b" contains a comma. Send each value as a separate item`,
		},
		{
			name:     "empty list",
			hostname: []string{},
			wantErr:  "hostname is an empty list. Omit hostname to not filter by it",
		},
		{
			name:     "empty item",
			hostname: []string{"a", " "},
			wantErr:  "hostname has an empty item. Remove the empty item",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			registry := &recordingNodeRegistry{}
			_, _, err := handleNodeRegistryList(registry)(t.Context(), nil, &nodeRegistryListParams{Hostname: tt.hostname})
			if err == nil || err.Error() != tt.wantErr || len(registry.queries) != 0 {
				t.Fatalf("error = %v, backend queries = %v; want error %q and no backend call", err, registry.queries, tt.wantErr)
			}
		})
	}
}

func TestNodeRegistryListPropagatesBackendErrors(t *testing.T) {
	backendErr := errors.New("invalid sync_status")
	registry := &recordingNodeRegistry{err: backendErr}
	result, _, err := handleNodeRegistryList(registry)(t.Context(), nil, &nodeRegistryListParams{SyncStatus: "gone"})
	if result != nil || !errors.Is(err, backendErr) {
		t.Fatalf("result = %+v, error = %v, want error %v", result, err, backendErr)
	}
}
