// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router/routertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticurl"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestModule_RegisterRoutes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	t.Cleanup(pool.Close)

	w := worker.NewMockWorker()
	metricsModule := metrics.NewModule(w, noop.NewMeterProvider(), "test-datacenter", slogt.New(t))
	module, err := NewModule(w, pool, metricsModule, nil, nil, nil, "", nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	if err != nil {
		t.Fatalf("NewModule() failed: %v", err)
	}

	mux := http.NewServeMux()
	module.RegisterAuthorizedRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewAllowAllAuthorizer()))
	handler := routertest.WithContext("test-datacenter", "#76b900", staticurl.NoopProvider(), mux)

	tests := []struct {
		name             string
		method           string
		path             string
		wantStatus       int
		wantBodyContains string
		wantAllow        string
	}{
		{
			name:             "overview",
			method:           http.MethodGet,
			path:             "/system/noderegistry",
			wantStatus:       http.StatusOK,
			wantBodyContains: "Node Registry Overview",
		},
		{
			name:             "get node by datacenter node ID",
			method:           http.MethodGet,
			path:             "/api/v0/noderegistry/get_node_by_id/missing-node",
			wantStatus:       http.StatusNotFound,
			wantBodyContains: "Node not found: missing-node",
		},
		{
			name:             "get node by hostname",
			method:           http.MethodGet,
			path:             "/api/v0/noderegistry/get_node_by_hostname/test-cluster/missing-host",
			wantStatus:       http.StatusNotFound,
			wantBodyContains: "Node not found: missing-host in cluster test-cluster",
		},
		{
			name:             "list clusters",
			method:           http.MethodGet,
			path:             "/api/v0/noderegistry/clusters",
			wantStatus:       http.StatusOK,
			wantBodyContains: `"clusters"`,
		},
		{
			name:             "list nodes",
			method:           http.MethodGet,
			path:             "/api/v1/noderegistry/nodes",
			wantStatus:       http.StatusOK,
			wantBodyContains: `"data":[]`,
		},
		{
			name:       "sync history route",
			method:     http.MethodPost,
			path:       "/api/v0/noderegistry/sync/history",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  http.MethodGet,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("%s %s status = %d, want %d: %s", tt.method, tt.path, rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantBodyContains != "" && !strings.Contains(rec.Body.String(), tt.wantBodyContains) {
				t.Fatalf("%s %s body does not contain %q: %s", tt.method, tt.path, tt.wantBodyContains, rec.Body.String())
			}
			if tt.wantAllow != "" && !strings.Contains(rec.Header().Get("Allow"), tt.wantAllow) {
				t.Fatalf("%s %s Allow = %q, want it to contain %q", tt.method, tt.path, rec.Header().Get("Allow"), tt.wantAllow)
			}
		})
	}
}

func TestAPIGetNodeByDatacenterNodeID(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)

	// Create test data
	testNode := &DatacenterNode{
		DatacenterNodeID: "test-node-001",
		ClusterID:        "test-cluster",
		Hostname:         "host001.example.com",
		IP:               mustParseAddr("192.168.1.10"),
		Tags:             []string{"gpu", "production"},
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "test-node-001",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-001",
			},
		},
	}

	// Insert test node using SetNodeIdentifiers
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{testNode},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	t.Run("successful retrieval", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_id/test-node-001", nil)
		req.SetPathValue("datacenter_node_id", "test-node-001")

		w := httptest.NewRecorder()
		ui.apiGetNodeByDatacenterNodeID(w, req)

		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Verify response structure
		require.Contains(t, response, "node")
		require.Contains(t, response, "datacenter_node_id")
		require.Contains(t, response, "timestamp")

		require.Equal(t, "test-node-001", response["datacenter_node_id"])

		// Verify node data
		nodeData, ok := response["node"].(map[string]interface{})
		require.True(t, ok)
		require.Equal(t, "test-node-001", nodeData["datacenter_node_id"])
		require.Equal(t, "test-cluster", nodeData["cluster_id"])
		require.Equal(t, "host001.example.com", nodeData["hostname"])
		// Verify sync status is in the sync object
		syncData, ok := nodeData["sync"].(map[string]interface{})
		require.True(t, ok)
		require.Equal(t, "current", syncData["status"])

		// Verify identifiers are included
		identifiers, ok := nodeData["identifiers"].(map[string]interface{})
		require.True(t, ok)
		require.Contains(t, identifiers, "slurm")
	})

	t.Run("node not found", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_id/non-existent", nil)
		req.SetPathValue("datacenter_node_id", "non-existent")

		w := httptest.NewRecorder()
		ui.apiGetNodeByDatacenterNodeID(w, req)

		require.Equal(t, http.StatusNotFound, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		require.Contains(t, response, "error")
		require.Contains(t, response, "datacenter_node_id")
		require.Contains(t, response, "timestamp")

		require.Equal(t, "non-existent", response["datacenter_node_id"])
		require.Contains(t, response["error"].(string), "Node not found")
	})

	t.Run("empty datacenter node ID", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_id/", nil)
		req.SetPathValue("datacenter_node_id", "")

		w := httptest.NewRecorder()
		ui.apiGetNodeByDatacenterNodeID(w, req)

		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		require.Contains(t, response, "error")
		require.Contains(t, response["error"].(string), "datacenter_node_id path parameter is required")
	})

	t.Run("no user context", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_id/test-node-001", nil)
		req.SetPathValue("datacenter_node_id", "test-node-001")
		// No user context set

		w := httptest.NewRecorder()
		ui.apiGetNodeByDatacenterNodeID(w, req)

		require.Equal(t, http.StatusOK, w.Code)

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Response should not contain user field
		require.NotContains(t, response, "user")
	})
}

func TestAPIGetNodeByHostname(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)

	// Create test data with same hostname in different clusters
	testNodes := []*DatacenterNode{
		{
			DatacenterNodeID: "cluster1-node-001",
			ClusterID:        "cluster1",
			Hostname:         "shared-host.example.com",
			IP:               mustParseAddr("192.168.1.10"),
			Tags:             []string{"gpu"},
			Identifiers:      map[string]*SystemNodeIdentifier{},
		},
		{
			DatacenterNodeID: "cluster2-node-001",
			ClusterID:        "cluster2",
			Hostname:         "shared-host.example.com",
			IP:               mustParseAddr("192.168.2.10"),
			Tags:             []string{"cpu"},
			Identifiers:      map[string]*SystemNodeIdentifier{},
		},
		{
			DatacenterNodeID: "cluster1-node-002",
			ClusterID:        "cluster1",
			Hostname:         "unique-host.example.com",
			IP:               mustParseAddr("192.168.1.11"),
			Tags:             []string{},
			Identifiers:      map[string]*SystemNodeIdentifier{},
		},
	}

	// Insert test nodes using SetNodeIdentifiers
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      testNodes,
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	t.Run("multiple nodes with same hostname - returns latest", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_hostname/cluster1/shared-host.example.com", nil)
		req.SetPathValue("cluster_id", "cluster1")
		req.SetPathValue("hostname", "shared-host.example.com")

		w := httptest.NewRecorder()
		ui.apiGetNodeByHostname(w, req)

		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Verify response structure - now returns single node, not array
		require.Contains(t, response, "node")
		require.Contains(t, response, "hostname")
		require.Contains(t, response, "timestamp")
		require.NotContains(t, response, "nodes") // Should not have nodes array
		require.NotContains(t, response, "count") // Should not have count

		require.Equal(t, "shared-host.example.com", response["hostname"])

		// Verify single node data - should be the latest (highest version)
		node, ok := response["node"].(map[string]interface{})
		require.True(t, ok)

		// Both test nodes have version 0, so we'll get one of them
		// The exact one depends on the order returned by the query
		datacenterNodeID := node["datacenter_node_id"].(string)
		require.True(t, datacenterNodeID == "cluster1-node-001" || datacenterNodeID == "cluster2-node-001")
		require.Equal(t, "shared-host.example.com", node["hostname"])
	})

	t.Run("single node with unique hostname", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_hostname/cluster1/unique-host.example.com", nil)
		req.SetPathValue("cluster_id", "cluster1")
		req.SetPathValue("hostname", "unique-host.example.com")

		w := httptest.NewRecorder()
		ui.apiGetNodeByHostname(w, req)

		require.Equal(t, http.StatusOK, w.Code)

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Verify response structure - single node, not array
		require.Contains(t, response, "node")
		require.Equal(t, "unique-host.example.com", response["hostname"])
		require.NotContains(t, response, "nodes") // Should not have nodes array
		require.NotContains(t, response, "count") // Should not have count

		node, ok := response["node"].(map[string]interface{})
		require.True(t, ok)
		require.Equal(t, "cluster1-node-002", node["datacenter_node_id"])
		// Verify sync status is in the sync object
		syncData, ok := node["sync"].(map[string]interface{})
		require.True(t, ok)
		require.Equal(t, "current", syncData["status"]) // All nodes inserted with SetNodeIdentifiers get "current" status
	})

	t.Run("hostname not found", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_hostname/cluster1/non-existent.example.com", nil)
		req.SetPathValue("cluster_id", "cluster1")
		req.SetPathValue("hostname", "non-existent.example.com")

		w := httptest.NewRecorder()
		ui.apiGetNodeByHostname(w, req)

		require.Equal(t, http.StatusNotFound, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		require.Contains(t, response, "error")
		require.Contains(t, response, "hostname")
		require.Contains(t, response, "timestamp")

		require.Equal(t, "non-existent.example.com", response["hostname"])
		require.Contains(t, response["error"].(string), "Node not found")
	})

	t.Run("empty hostname", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_hostname/cluster1/", nil)
		req.SetPathValue("cluster_id", "cluster1")
		req.SetPathValue("hostname", "")

		w := httptest.NewRecorder()
		ui.apiGetNodeByHostname(w, req)

		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		require.Contains(t, response, "error")
		require.Contains(t, response["error"].(string), "hostname path parameter is required")
	})

	t.Run("database error handling", func(t *testing.T) {
		// Close the pool to simulate database error
		pool.Close()

		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_hostname/cluster1/test.example.com", nil)
		req.SetPathValue("cluster_id", "cluster1")
		req.SetPathValue("hostname", "test.example.com")

		w := httptest.NewRecorder()
		ui.apiGetNodeByHostname(w, req)

		require.Equal(t, http.StatusInternalServerError, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		require.Contains(t, response, "error")
		require.Contains(t, response["error"].(string), "Failed to query node")
	})
}

// Test helper to verify JSON response structure consistency
func TestAPIResponseStructure(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)

	// Create a test node
	testNode := &DatacenterNode{
		DatacenterNodeID: "test-node-001",
		ClusterID:        "test-cluster",
		Hostname:         "host001.example.com",
		IP:               mustParseAddr("192.168.1.10"),
		Tags:             []string{"gpu"},
		Identifiers:      map[string]*SystemNodeIdentifier{},
	}

	// Insert test node using SetNodeIdentifiers
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{testNode},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	t.Run("byNodeId success response has consistent structure", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_id/test-node-001", nil)
		req.SetPathValue("datacenter_node_id", "test-node-001")

		w := httptest.NewRecorder()
		ui.apiGetNodeByDatacenterNodeID(w, req)

		require.Equal(t, http.StatusOK, w.Code)

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Verify all required fields are present
		requiredFields := []string{"node", "datacenter_node_id", "timestamp"}
		for _, field := range requiredFields {
			require.Contains(t, response, field, fmt.Sprintf("Response missing required field: %s", field))
		}

		// Verify user field is NOT present (we removed it)
		require.NotContains(t, response, "user")

		// Verify no error field in success response
		require.NotContains(t, response, "error")
	})

	t.Run("byHostname success response has consistent structure", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_hostname/test-cluster/host001.example.com", nil)
		req.SetPathValue("cluster_id", "test-cluster")
		req.SetPathValue("hostname", "host001.example.com")

		w := httptest.NewRecorder()
		ui.apiGetNodeByHostname(w, req)

		require.Equal(t, http.StatusOK, w.Code)

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Verify all required fields are present (returns single node, not array)
		requiredFields := []string{"node", "hostname", "timestamp"}
		for _, field := range requiredFields {
			require.Contains(t, response, field, fmt.Sprintf("Response missing required field: %s", field))
		}

		// Verify user and count fields are NOT present (we removed them)
		require.NotContains(t, response, "user")
		require.NotContains(t, response, "count")
		require.NotContains(t, response, "nodes") // Returns "node" not "nodes"

		// Verify no error field in success response
		require.NotContains(t, response, "error")
	})

	t.Run("error responses have consistent structure", func(t *testing.T) {
		// Test byNodeId error response
		req := httptest.NewRequest("GET", "/api/v0/noderegistry/get_node_by_id/non-existent", nil)
		req.SetPathValue("datacenter_node_id", "non-existent")

		w := httptest.NewRecorder()
		ui.apiGetNodeByDatacenterNodeID(w, req)

		require.Equal(t, http.StatusNotFound, w.Code)

		var response map[string]interface{}
		err := json.Unmarshal(w.Body.Bytes(), &response)
		require.NoError(t, err)

		// Verify error response structure
		errorFields := []string{"error", "datacenter_node_id", "timestamp"}
		for _, field := range errorFields {
			require.Contains(t, response, field, fmt.Sprintf("Error response missing required field: %s", field))
		}

		// Verify user field is NOT present (we removed it)
		require.NotContains(t, response, "user")

		// Verify no success fields in error response
		require.NotContains(t, response, "node")
		require.NotContains(t, response, "nodes")
		require.NotContains(t, response, "count")
	})
}

func TestNodeRegistryUI_CSVExport(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)

	// Create test data
	testNode := &DatacenterNode{
		DatacenterNodeID: "test-node-001",
		ClusterID:        "test-cluster",
		Hostname:         "host001.example.com",
		IP:               mustParseAddr("192.168.1.10"),
		Tags:             []string{"gpu", "production"},
		Categories:       []string{"host", "model:Compute"},
		Identifiers:      map[string]*SystemNodeIdentifier{},
	}

	// Insert test node
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{testNode},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	// Register routes
	mux := http.NewServeMux()
	ui.registerRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewAllowAllAuthorizer()))

	// Wrap with test context
	h := routertest.WithContext("test-dc", "#000", staticurl.NoopProvider(), mux)

	// Test CSV export endpoint
	req := httptest.NewRequest(http.MethodGet, "/system/noderegistry?format=csv", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
	if !strings.Contains(rec.Header().Get("Content-Type"), "text/csv") {
		t.Errorf("expected CSV Content-Type, got %s", rec.Header().Get("Content-Type"))
	}
	for _, value := range []string{"Categories", "model:Compute"} {
		if !strings.Contains(rec.Body.String(), value) {
			t.Errorf("CSV export does not contain %q", value)
		}
	}
}

func TestNodeRegistryUI_Categories(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	t.Cleanup(pool.Close)

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)
	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node-001",
			ClusterID:        "cluster-a",
			Hostname:         "host-001",
			Categories:       []string{"host", "model:Compute [Gen2]+"},
		},
		{
			DatacenterNodeID: "node-002",
			ClusterID:        "cluster-a",
			Hostname:         "host-002",
			Categories:       []string{"host", "model:Compute [Gen2]+ XL"},
		},
		{
			DatacenterNodeID: "node-003",
			ClusterID:        "cluster-a",
			Hostname:         "host-003",
		},
		{
			DatacenterNodeID: "node-004",
			ClusterID:        "cluster-b",
			Hostname:         "host-004",
			Categories:       []string{"model:<Compute & More>"},
		},
	}
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      nodes,
		SyncSource: SyncSourceDangerousInsert,
	})
	if err != nil {
		t.Fatalf("SetNodeIdentifiers() failed: %v", err)
	}

	mux := http.NewServeMux()
	ui.registerRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewAllowAllAuthorizer()))
	handler := routertest.WithContext("test-dc", "#000", staticurl.NoopProvider(), mux)

	tests := []struct {
		name       string
		category   string
		cluster    string
		wantIDs    []string
		wantBadges []string
	}{
		{
			name:       "displays categories and retains uncategorized nodes",
			wantIDs:    []string{"node-001", "node-002", "node-003", "node-004"},
			wantBadges: []string{"host", "model:Compute [Gen2]+", "model:&lt;Compute &amp; More&gt;"},
		},
		{
			name:       "matches the full category literally",
			category:   "model:Compute [Gen2]+",
			wantIDs:    []string{"node-001"},
			wantBadges: []string{"host", "model:Compute [Gen2]+"},
		},
		{
			name:     "does not match a partial category",
			category: "model:Compute",
		},
		{
			name:     "combines category and cluster filters",
			category: "model:Compute [Gen2]+",
			cluster:  "^cluster-b$",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/system/noderegistry", nil)
			query := req.URL.Query()
			query.Set("filter_categories", tt.category)
			query.Set("filter_cluster_id", tt.cluster)
			req.URL.RawQuery = query.Encode()
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected status %d, got %d: %s", http.StatusOK, rec.Code, rec.Body.String())
			}

			body := rec.Body.String()
			if !strings.Contains(body, `data-col-id="categories"`) {
				t.Error("category column is missing")
			}
			for _, node := range nodes {
				want := slices.Contains(tt.wantIDs, node.DatacenterNodeID)
				if got := strings.Contains(body, node.DatacenterNodeID); got != want {
					t.Errorf("node %q presence = %t, want %t", node.DatacenterNodeID, got, want)
				}
			}
			for _, category := range tt.wantBadges {
				if !strings.Contains(body, `<nve-badge color="blue-cobalt">`+category+`</nve-badge>`) {
					t.Errorf("category badge %q is missing", category)
				}
			}
		})
	}
}

func TestNodeRegistryUI_SystemNodeIDsAreEscaped(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	t.Cleanup(pool.Close)

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)
	system := `slurm"><img src=x onerror="alert(1)">`
	systemNodeID := `node"><script>alert(2)</script>`
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{{
			DatacenterNodeID: "node-001",
			ClusterID:        "cluster-a",
			Hostname:         "host-001",
			Identifiers: map[string]*SystemNodeIdentifier{
				system: {DatacenterNodeID: "node-001", SystemName: system, SystemNodeID: systemNodeID},
			},
		}},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	mux := http.NewServeMux()
	ui.registerRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewAllowAllAuthorizer()))
	handler := routertest.WithContext("test-dc", "#000", staticurl.NoopProvider(), mux)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/system/noderegistry", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	body := rec.Body.String()
	want := `<maestro-system-node-id-tag system="slurm&#34;&gt;&lt;img src=x onerror=&#34;alert(1)&#34;&gt;" node-id="node&#34;&gt;&lt;script&gt;alert(2)&lt;/script&gt;"></maestro-system-node-id-tag>`
	require.Contains(t, body, want)
	require.NotContains(t, body, `<img src=x`)
	require.NotContains(t, body, `<script>alert(2)`)
}

func TestNodeRegistryTableProvider_RegexFilter(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)
	ui := newNoderegistryUI(store, nil)
	provider := &noderegistryNodeTableProvider{store: store, ui: ui}

	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node-alpha-001",
			ClusterID:        "cluster-prod",
			Hostname:         "host-alpha-001.example.com",
			IP:               mustParseAddr("10.0.1.1"),
			Tags:             []string{"gpu", "production"},
		},
		{
			DatacenterNodeID: "node-alpha-002",
			ClusterID:        "cluster-prod",
			Hostname:         "host-alpha-002.example.com",
			IP:               mustParseAddr("10.0.1.2"),
			Tags:             []string{"cpu", "production"},
		},
		{
			DatacenterNodeID: "node-beta-001",
			ClusterID:        "cluster-staging",
			Hostname:         "host-beta-001.example.com",
			IP:               mustParseAddr("10.0.2.1"),
			Tags:             []string{"gpu", "staging"},
		},
	}
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      nodes,
		SyncSource: SyncSourceDangerousInsert,
	})
	if err != nil {
		t.Fatalf("SetNodeIdentifiers() error = %v", err)
	}

	getIDs := func(t *testing.T, filters map[string]string) []string {
		t.Helper()
		result, err := provider.GetData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 100, Filters: filters})
		if err != nil {
			t.Fatalf("GetData() error = %v", err)
		}
		var ids []string
		for _, row := range result.Rows {
			if m, ok := row.(map[string]any); ok {
				if id, ok := m["datacenter_node_id"].(string); ok {
					ids = append(ids, id)
				}
			}
		}
		return ids
	}

	t.Run("partial match on cluster_id", func(t *testing.T) {
		ids := getIDs(t, map[string]string{"cluster_id": "prod"})
		if len(ids) != 2 {
			t.Errorf("expected 2 nodes, got %d: %v", len(ids), ids)
		}
	})

	t.Run("anchored cluster_id", func(t *testing.T) {
		ids := getIDs(t, map[string]string{"cluster_id": "^cluster-prod$"})
		if len(ids) != 2 {
			t.Errorf("expected 2 cluster-prod nodes, got %d: %v", len(ids), ids)
		}
	})

	t.Run("alternation on cluster_id", func(t *testing.T) {
		ids := getIDs(t, map[string]string{"cluster_id": "prod|staging"})
		if len(ids) != 3 {
			t.Errorf("expected 3 nodes, got %d: %v", len(ids), ids)
		}
	})

	t.Run("partial match on tags", func(t *testing.T) {
		ids := getIDs(t, map[string]string{"tags": "gpu"})
		if len(ids) != 2 {
			t.Errorf("expected 2 gpu nodes, got %d: %v", len(ids), ids)
		}
	})

	t.Run("invalid regex returns error", func(t *testing.T) {
		_, err := provider.GetData(ctx, htmlutil.TableRequest{
			Page: 1, PageSize: 10,
			Filters: map[string]string{"cluster_id": "[invalid"},
		})
		if err == nil {
			t.Fatal("expected error for invalid regex, got nil")
		}
	})
}

func TestResolveDisplaySource(t *testing.T) {
	tests := []struct {
		name           string
		syncedBy       string
		dataSourceName string
		want           string
	}{
		{
			name:           "syncnoderegistry resolved to BCM",
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "BCM",
			want:           "BCM",
		},
		{
			name:           "syncnoderegistry with empty data source returns empty",
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "",
			want:           "",
		},
		{
			name:           "dangerous_insert passes through",
			syncedBy:       SyncSourceDangerousInsert,
			dataSourceName: "BCM",
			want:           SyncSourceDangerousInsert,
		},
		{
			name:           "empty syncedBy passes through",
			syncedBy:       "",
			dataSourceName: "BCM",
			want:           "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := resolveDisplaySource(tt.syncedBy, tt.dataSourceName)
			if got != tt.want {
				t.Errorf("resolveDisplaySource(%q, %q) = %q, want %q", tt.syncedBy, tt.dataSourceName, got, tt.want)
			}
		})
	}
}

func TestFormatSyncedBy(t *testing.T) {
	tests := []struct {
		name           string
		syncedBy       string
		dataSourceName string
		want           string
	}{
		{
			name:           "empty returns System",
			syncedBy:       "",
			dataSourceName: "",
			want:           "System",
		},
		{
			name:           "syncnoderegistry resolved to BCM",
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "BCM",
			want:           "BCM",
		},
		{
			name:           "dangerous_insert passed through",
			syncedBy:       SyncSourceDangerousInsert,
			dataSourceName: "",
			want:           SyncSourceDangerousInsert,
		},
		{
			name:           "syncnoderegistry with no resolved name returns System",
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "",
			want:           "System",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ui := &noderegistryUI{}
			got := ui.formatSyncedBy(tt.syncedBy, tt.dataSourceName)
			if got != tt.want {
				t.Errorf("formatSyncedBy(%q, %q) = %q, want %q", tt.syncedBy, tt.dataSourceName, got, tt.want)
			}
		})
	}
}

func TestGetSyncStatusExplanation(t *testing.T) {
	tests := []struct {
		name           string
		status         SyncStatus
		syncedBy       string
		dataSourceName string
		contains       []string
	}{
		{
			name:           "current with resolved source",
			status:         SyncStatusCurrent,
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "BCM",
			contains:       []string{"<strong>BCM</strong>", "actively reported"},
		},
		{
			name:           "stale with resolved source",
			status:         SyncStatusStale,
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "GCP API",
			contains:       []string{"<strong>GCP API</strong>", "no longer reported"},
		},
		{
			name:           "unknown status shows legacy message",
			status:         SyncStatusUnknown,
			syncedBy:       "",
			dataSourceName: "",
			contains:       []string{"schedule_populate_node_registry", "Legacy data"},
		},
		{
			name:           "current with empty syncedBy falls back to datacenter API",
			status:         SyncStatusCurrent,
			syncedBy:       "",
			dataSourceName: "",
			contains:       []string{"the datacenter API"},
		},
		{
			name:           "current with syncnoderegistry but no resolved data source",
			status:         SyncStatusCurrent,
			syncedBy:       SyncSourceNodeRegistry,
			dataSourceName: "",
			contains:       []string{"the datacenter API"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ui := &noderegistryUI{}
			got := ui.getSyncStatusExplanation(tt.status, tt.syncedBy, tt.dataSourceName)
			for _, substr := range tt.contains {
				if !strings.Contains(got, substr) {
					t.Errorf("getSyncStatusExplanation(%q, %q) = %q, want to contain %q", tt.status, tt.syncedBy, got, substr)
				}
			}
		})
	}
}
