// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type recordingNodeRegistry struct {
	calls      []nodeRegistryLookupParams
	queries    []url.Values
	listArgs   []noderegistry.ListNodesWithFiltersArgs
	listResult noderegistry.ListNodesWithFiltersResult
	scope      string
	ctx        context.Context
	node       *noderegistry.DatacenterNode
	page       noderegistry.NodesPage
	err        error
}

func (r *recordingNodeRegistry) GetNodeCtx(ctx context.Context, id string) (*noderegistry.DatacenterNode, error) {
	r.calls = append(r.calls, nodeRegistryLookupParams{DatacenterNodeID: id})
	r.ctx = ctx
	return r.node, r.err
}

func (r *recordingNodeRegistry) GetNodeByHostnameCtx(ctx context.Context, scope, hostname string) (*noderegistry.DatacenterNode, error) {
	r.calls = append(r.calls, nodeRegistryLookupParams{Hostname: hostname})
	r.ctx = ctx
	r.scope = scope
	return r.node, r.err
}

func (r *recordingNodeRegistry) Nodes(ctx context.Context, query url.Values) (noderegistry.NodesPage, error) {
	r.queries = append(r.queries, query)
	r.ctx = ctx
	return r.page, r.err
}

func (r *recordingNodeRegistry) ListNodesWithFiltersCtx(ctx context.Context, args noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error) {
	r.listArgs = append(r.listArgs, args)
	r.ctx = ctx
	return &r.listResult, r.err
}

func TestNodeRegistryLookup(t *testing.T) {
	const tenantID = "00000000-0000-4000-8000-000000000017"
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantID)
	syncedAt := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	want := &noderegistry.DatacenterNode{
		TenantUUID:       uuid.MustParse(tenantID),
		DatacenterNodeID: "serial-17",
		Hostname:         "worker-17",
		IP:               netip.MustParseAddr("192.0.2.17"),
		UpdatedAt:        syncedAt,
		Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
			"Slurm": {DatacenterNodeID: "serial-17", SystemName: "Slurm", SystemNodeID: "Worker-17", UpdatedAt: syncedAt, Version: 2},
		},
		Version:    3,
		Tags:       []string{"gpu"},
		Categories: []string{"compute"},
		Sync:       noderegistry.SyncInfo{Status: noderegistry.SyncStatusStale, LastSyncedAt: &syncedAt, SyncedBy: "syncnoderegistry"},
	}

	for _, params := range []nodeRegistryLookupParams{
		{Hostname: want.Hostname},
		{DatacenterNodeID: want.DatacenterNodeID},
		{SystemName: "Slurm", SystemNodeID: "Worker-17"},
	} {
		node := *want
		registry := &recordingNodeRegistry{
			node:       &node,
			listResult: noderegistry.ListNodesWithFiltersResult{Nodes: []*noderegistry.DatacenterNode{&node}, Total: 1},
		}
		result, _, err := handleNodeRegistryLookup(registry)(ctx, nil, &params)
		if err != nil {
			t.Fatal(err)
		}
		if params.SystemName != "" {
			wantArgs := noderegistry.ListNodesWithFiltersArgs{
				SystemIdentifierFilter: noderegistry.SystemIdentifierFilter{
					SystemName:         params.SystemName,
					ExactSystemNodeIDs: []string{params.SystemNodeID},
				},
				Page:     1,
				PageSize: 10,
			}
			if len(registry.calls) != 0 || !reflect.DeepEqual(registry.listArgs, []noderegistry.ListNodesWithFiltersArgs{wantArgs}) {
				t.Fatalf("lookup for %+v made calls %+v and list requests %+v", params, registry.calls, registry.listArgs)
			}
		} else if !reflect.DeepEqual(registry.calls, []nodeRegistryLookupParams{params}) || registry.scope != "" || len(registry.listArgs) != 0 {
			t.Fatalf("lookup for %+v made calls %+v with cluster %q", params, registry.calls, registry.scope)
		}
		if got := tenantcontext.ResolveUUIDFromContext(registry.ctx); got == nil || got.String() != tenantID {
			t.Fatalf("lookup tenant = %v, want %s", got, tenantID)
		}
		if result == nil || len(result.Content) != 1 {
			t.Fatalf("expected one result item, got %+v", result)
		}
		payload, ok := result.Content[0].(*mcp.TextContent)
		if !ok {
			t.Fatalf("content type = %T, want *mcp.TextContent", result.Content[0])
		}
		var got noderegistry.DatacenterNode
		if err := json.Unmarshal([]byte(payload.Text), &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(&got, want) {
			t.Fatalf("returned record = %+v, want %+v", got, want)
		}
	}
}

func TestNodeRegistryLookupRejectsInvalidSelectors(t *testing.T) {
	const want = "provide exactly one of hostname, datacenter_node_id, or the pair system_name and system_node_id"
	for _, params := range []*nodeRegistryLookupParams{
		nil,
		{},
		{Hostname: "worker-17", DatacenterNodeID: "serial-17"},
		{SystemName: "slurm"},
		{SystemNodeID: "worker-17"},
		{Hostname: "worker-17", SystemName: "slurm"},
		{Hostname: "worker-17", SystemNodeID: "worker-17"},
		{DatacenterNodeID: "serial-17", SystemName: "slurm"},
		{DatacenterNodeID: "serial-17", SystemNodeID: "worker-17"},
		{Hostname: "worker-17", SystemName: "slurm", SystemNodeID: "worker-17"},
		{DatacenterNodeID: "serial-17", SystemName: "slurm", SystemNodeID: "worker-17"},
	} {
		registry := &recordingNodeRegistry{}
		_, _, err := handleNodeRegistryLookup(registry)(t.Context(), nil, params)
		if err == nil || err.Error() != want || len(registry.calls) != 0 || len(registry.listArgs) != 0 || len(registry.queries) != 0 {
			t.Fatalf("input %+v: error = %v, want %q, backend calls = %+v, list requests = %+v, queries = %+v", params, err, want, registry.calls, registry.listArgs, registry.queries)
		}
	}
}

func TestNodeRegistryLookupSystemIdentifierRequiresOneMatch(t *testing.T) {
	params := &nodeRegistryLookupParams{SystemName: "inventory", SystemNodeID: "machine-17"}
	registry := &recordingNodeRegistry{}
	lookup := handleNodeRegistryLookup(registry)
	const notFound = `node not found in noderegistry: system_name "inventory", system_node_id "machine-17"`
	if result, _, err := lookup(t.Context(), nil, params); result != nil || !errors.Is(err, noderegistry.ErrNodeNotFound) || err.Error() != notFound {
		t.Fatalf("no matches: result = %+v, error = %v, want ErrNodeNotFound with text %q", result, err, notFound)
	}

	nodes := []*noderegistry.DatacenterNode{
		{DatacenterNodeID: "serial-17"},
		{DatacenterNodeID: "serial-18"},
		{DatacenterNodeID: "serial-19"},
		{DatacenterNodeID: "serial-20"},
		{DatacenterNodeID: "serial-21"},
		{DatacenterNodeID: "serial-22"},
		{DatacenterNodeID: "serial-23"},
		{DatacenterNodeID: "serial-24"},
		{DatacenterNodeID: "serial-25"},
		{DatacenterNodeID: "serial-26"},
	}
	const prefix = `multiple nodes match system_name "inventory" and system_node_id "machine-17" `
	const firstTen = `["serial-17" "serial-18" "serial-19" "serial-20" "serial-21" "serial-22" "serial-23" "serial-24" "serial-25" "serial-26"]`
	for _, tc := range []struct {
		total int
		want  string
	}{
		{2, prefix + `(datacenter node IDs ["serial-17" "serial-18"])`},
		{10, prefix + "(datacenter node IDs " + firstTen + ")"},
		{11, prefix + "(showing 10 of 11 datacenter node IDs " + firstTen + ")"},
		{25, prefix + "(showing 10 of 25 datacenter node IDs " + firstTen + ")"},
	} {
		registry.listResult = noderegistry.ListNodesWithFiltersResult{Nodes: nodes[:min(tc.total, len(nodes))], Total: tc.total}
		result, _, err := lookup(t.Context(), nil, params)
		if result != nil || err == nil || err.Error() != tc.want {
			t.Errorf("%d matches: result = %+v, error = %v, want %q", tc.total, result, err, tc.want)
		}
	}
}

func TestNodeRegistryLookupPropagatesBackendErrors(t *testing.T) {
	tests := []struct {
		params nodeRegistryLookupParams
		err    error
	}{
		{nodeRegistryLookupParams{Hostname: "worker-17"}, pgx.ErrNoRows},
		{nodeRegistryLookupParams{DatacenterNodeID: "serial-17"}, noderegistry.ErrNodeNotFound},
		{nodeRegistryLookupParams{Hostname: "worker-17"}, errors.New("registry unavailable")},
		{nodeRegistryLookupParams{SystemName: "slurm", SystemNodeID: "worker-17"}, errors.New("list failed")},
	}
	for _, tt := range tests {
		registry := &recordingNodeRegistry{err: tt.err}
		result, _, err := handleNodeRegistryLookup(registry)(t.Context(), nil, &tt.params)
		if result != nil || !errors.Is(err, tt.err) {
			t.Fatalf("input %+v: result = %+v, error = %v, want error %v", tt.params, result, err, tt.err)
		}
	}
}
