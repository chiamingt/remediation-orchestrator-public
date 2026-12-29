// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// SeedRegistryNodes seeds node registry rows (one node per hostname, datacenter
// node ID == hostname), which explicit-node screentest selection resolves
// through.
//
// Nodes are owned by the default tenant (the store resolves the tenant from the
// ambient context, and t.Context() carries none). Multi-tenant tests that need
// per-tenant registry rows must use SeedRegistryNodesForTenant instead.
func SeedRegistryNodes(t *testing.T, env *TestEnvironment, hostnames ...string) {
	t.Helper()
	seedRegistryNodes(t, t.Context(), env, hostnames...)
}

// SeedRegistryNodesForTenant seeds the same registry rows as SeedRegistryNodes
// but owned by tenantUUID. The store resolves the tenant from the ambient
// context, so the tenant must be injected there for explicit-node selection
// under that tenant to resolve.
func SeedRegistryNodesForTenant(t *testing.T, env *TestEnvironment, tenantUUID uuid.UUID, hostnames ...string) {
	t.Helper()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	seedRegistryNodes(t, ctx, env, hostnames...)
}

func seedRegistryNodes(t *testing.T, ctx context.Context, env *TestEnvironment, hostnames ...string) {
	t.Helper()
	hostnameToDatacenterNodeID := make(map[string]string, len(hostnames))
	for _, h := range hostnames {
		hostnameToDatacenterNodeID[h] = h
	}
	seedRegistryNodeIDs(t, ctx, env, hostnameToDatacenterNodeID)
}

func seedRegistryNodeIDs(t *testing.T, ctx context.Context, env *TestEnvironment, hostnameToDatacenterNodeID map[string]string) {
	t.Helper()
	nodes := make([]*noderegistry.DatacenterNode, 0, len(hostnameToDatacenterNodeID))
	for hostname, datacenterNodeID := range hostnameToDatacenterNodeID {
		nodes = append(nodes, &noderegistry.DatacenterNode{
			DatacenterNodeID: datacenterNodeID,
			Hostname:         hostname,
		})
	}
	nrStore := noderegistry.NewNodeRegistryStore(env.Pool, nil)
	if _, err := nrStore.SetNodeIdentifiers(ctx, noderegistry.SetNodeIdentifiersArgs{
		Nodes:      nodes,
		SyncSource: registrySeedSource,
	}); err != nil {
		t.Fatalf("Failed to seed node registry: %v", err)
	}
}

const registrySeedSource = "integration-test-seed"

type seededRegistryNode struct {
	hostname          string
	systemNodeID      string
	identifierVersion int
}

// requireSeededRegistryRecord fails the test unless body is an MCP tool result
// whose only content is the tenant's seeded record and latest inventory ID.
func requireSeededRegistryRecord(t *testing.T, body string, tenantUUID uuid.UUID, datacenterNodeID string, want seededRegistryNode) {
	t.Helper()
	var got noderegistry.DatacenterNode
	text := decodeRegistryToolText(t, body, &got)
	requireSeededRegistryNode(t, got, text, tenantUUID, datacenterNodeID, want)
}

// requireSeededRegistryPage fails the test unless body is an MCP tool result
// whose only content is one complete page of the tenant's seeded records.
func requireSeededRegistryPage(t *testing.T, body string, tenantUUID uuid.UUID, want map[string]seededRegistryNode) {
	t.Helper()
	var page noderegistry.NodesPage
	text := decodeRegistryToolText(t, body, &page)
	if page.TotalCount != len(want) || len(page.Data) != len(want) || page.HasMore {
		t.Fatalf("registry page has %d of %d records, has_more %t, want %d records: %s", len(page.Data), page.TotalCount, page.HasMore, len(want), text)
	}
	for _, node := range page.Data {
		expected, ok := want[node.DatacenterNodeID]
		if !ok {
			t.Fatalf("registry page has unexpected record %q: %s", node.DatacenterNodeID, text)
		}
		requireSeededRegistryNode(t, *node, text, tenantUUID, node.DatacenterNodeID, expected)
	}
}

// decodeRegistryToolText decodes the only text content of the MCP tool result
// in body into v, rejecting fields that v does not have, and returns the text.
func decodeRegistryToolText(t *testing.T, body string, v any) string {
	t.Helper()
	// The JSON-RPC message arrives alone or as the data of one SSE event.
	start := strings.Index(body, "{")
	if start < 0 {
		t.Fatalf("no JSON-RPC message in body %s", body)
	}
	var rpc struct {
		Error  json.RawMessage `json:"error"`
		Result struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.NewDecoder(strings.NewReader(body[start:])).Decode(&rpc); err != nil {
		t.Fatalf("decode JSON-RPC message: %v, body %s", err, body)
	}
	content := rpc.Result.Content
	if rpc.Error != nil || rpc.Result.IsError || len(content) != 1 || content[0].Type != "text" {
		t.Fatalf("want one text result, got body %s", body)
	}

	decoder := json.NewDecoder(strings.NewReader(content[0].Text))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		t.Fatalf("decode registry tool result: %v, text %s", err, content[0].Text)
	}
	return content[0].Text
}

// The database sets the timestamps, so they only have to be set.
func requireSeededRegistryNode(t *testing.T, got noderegistry.DatacenterNode, text string, tenantUUID uuid.UUID, datacenterNodeID string, seed seededRegistryNode) {
	t.Helper()
	identifier := got.Identifiers["inventory"]
	if identifier == nil || identifier.UpdatedAt.IsZero() {
		t.Fatalf("missing inventory identifier or update time: %s", text)
	}
	if got.UpdatedAt.IsZero() || got.Sync.LastSyncedAt == nil || got.Sync.LastSyncedAt.IsZero() {
		t.Fatalf("registry record has unset times: %s", text)
	}
	got.UpdatedAt, got.Sync.LastSyncedAt = time.Time{}, nil
	want := noderegistry.DatacenterNode{
		TenantUUID:       tenantUUID,
		DatacenterNodeID: datacenterNodeID,
		Hostname:         seed.hostname,
		Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
			"inventory": {
				DatacenterNodeID: datacenterNodeID,
				SystemName:       "inventory",
				SystemNodeID:     seed.systemNodeID,
				Version:          seed.identifierVersion,
				UpdatedAt:        identifier.UpdatedAt,
			},
		},
		Tags:       []string{},
		Categories: []string{},
		Sync:       noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent, SyncedBy: registrySeedSource},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("registry record = %+v, want %+v, text %s", got, want, text)
	}
}
