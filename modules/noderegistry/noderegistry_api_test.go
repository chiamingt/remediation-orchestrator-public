// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse/httpresponsetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

func TestModuleNodes(t *testing.T) {
	ctx := t.Context()
	store := NewNodeRegistryStore(dbtest.NewMaestroTestDB(t), nil)
	module := &Module{store: store}

	seed := func(nodes ...*DatacenterNode) {
		t.Helper()
		if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: nodes, SyncSource: SyncSourceDangerousInsert}); err != nil {
			t.Fatal(err)
		}
	}
	// The stale node sorts first by hostname, and the hostname order of the
	// current nodes differs from their ID order.
	seed(&DatacenterNode{DatacenterNodeID: "node-0-gone", Hostname: "host-0-gone"})
	if _, err := store.markAllCurrentNodesStale(ctx, markAllCurrentNodesStaleArgs{}); err != nil {
		t.Fatal(err)
	}
	seed(
		&DatacenterNode{
			DatacenterNodeID: "node-a", Hostname: "host-c",
			Tags: []string{"gpu", "rack-1"}, Categories: []string{"compute"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {DatacenterNodeID: "node-a", SystemName: "slurm", SystemNodeID: "slurm-a"},
			},
		},
		&DatacenterNode{DatacenterNodeID: "node-b", Hostname: "host-a", Tags: []string{"gpu"}},
		&DatacenterNode{DatacenterNodeID: "node-c", Hostname: "host-b", Categories: []string{"storage"}},
	)

	tests := []struct {
		name        string
		query       string
		wantIDs     []string
		wantTotal   int
		wantPage    int
		wantSize    int
		wantHasMore bool
	}{
		{name: "current nodes by hostname by default", query: "", wantIDs: []string{"node-b", "node-c", "node-a"}, wantTotal: 3, wantPage: 1, wantSize: 100},
		{name: "any puts current nodes first", query: "sync_status=any", wantIDs: []string{"node-b", "node-c", "node-a", "node-0-gone"}, wantTotal: 4, wantPage: 1, wantSize: 100},
		{name: "stale only", query: "sync_status=stale", wantIDs: []string{"node-0-gone"}, wantTotal: 1, wantPage: 1, wantSize: 100},
		{name: "exact hostnames", query: "hostname=host-a,host-c", wantIDs: []string{"node-b", "node-a"}, wantTotal: 2, wantPage: 1, wantSize: 100},
		{name: "exact datacenter node ID", query: "datacenter_node_id=node-b", wantIDs: []string{"node-b"}, wantTotal: 1, wantPage: 1, wantSize: 100},
		{name: "system identifier", query: "system_name=slurm&system_node_id=slurm-a,slurm-x", wantIDs: []string{"node-a"}, wantTotal: 1, wantPage: 1, wantSize: 100},
		{name: "tags match all", query: "tags=gpu,rack-1", wantIDs: []string{"node-a"}, wantTotal: 1, wantPage: 1, wantSize: 100},
		{name: "categories match any", query: "categories=compute,storage", wantIDs: []string{"node-c", "node-a"}, wantTotal: 2, wantPage: 1, wantSize: 100},
		{name: "first page has more", query: "page_size=2", wantIDs: []string{"node-b", "node-c"}, wantTotal: 3, wantPage: 1, wantSize: 2, wantHasMore: true},
		{name: "last page", query: "page=2&page_size=2", wantIDs: []string{"node-a"}, wantTotal: 3, wantPage: 2, wantSize: 2},
		{name: "empty page past the end", query: "page=3&page_size=2", wantIDs: []string{}, wantTotal: 3, wantPage: 3, wantSize: 2},
		{name: "tenant parameter is accepted", query: "tenant=default&datacenter_node_id=node-b", wantIDs: []string{"node-b"}, wantTotal: 1, wantPage: 1, wantSize: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			page, err := module.Nodes(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			gotIDs := make([]string, 0, len(page.Data))
			for _, node := range page.Data {
				gotIDs = append(gotIDs, node.DatacenterNodeID)
			}
			if !reflect.DeepEqual(gotIDs, tt.wantIDs) {
				t.Errorf("IDs = %v, want %v", gotIDs, tt.wantIDs)
			}
			if page.TotalCount != tt.wantTotal || page.Page != tt.wantPage || page.PageSize != tt.wantSize || page.HasMore != tt.wantHasMore {
				t.Errorf("page = {total %d, page %d, size %d, more %t}, want {%d, %d, %d, %t}",
					page.TotalCount, page.Page, page.PageSize, page.HasMore, tt.wantTotal, tt.wantPage, tt.wantSize, tt.wantHasMore)
			}
		})
	}

	t.Run("record carries identifiers and sync status", func(t *testing.T) {
		page, err := module.Nodes(ctx, url.Values{"datacenter_node_id": {"node-a"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Data) != 1 {
			t.Fatalf("got %d records, want 1", len(page.Data))
		}
		node := page.Data[0]
		if id := node.Identifiers["slurm"]; id == nil || id.SystemNodeID != "slurm-a" {
			t.Errorf("slurm identifier = %+v, want slurm-a", id)
		}
		if node.Sync.Status != SyncStatusCurrent || node.Sync.SyncedBy != SyncSourceDangerousInsert {
			t.Errorf("sync = %+v, want current from %s", node.Sync, SyncSourceDangerousInsert)
		}
	})
}

func TestModuleNodesRejectsInvalidQueries(t *testing.T) {
	module := &Module{store: NewNodeRegistryStore(dbtest.NewMaestroTestDB(t), nil)}
	tests := []struct {
		query, wantMessage string
	}{
		{"bogus=c", "unknown query parameter(s): bogus"},
		{"hostname=host-a&hostname=host-b", "repeated query parameter(s): hostname"},
		{"hostname=", "empty query parameter(s): hostname"},
		{"tags=,,", "invalid tags: no values"},
		{"sync_status=historical", `invalid sync_status: "historical" must be current, stale, unknown or any`},
		{"system_name=slurm", "system_name and system_node_id must be supplied together"},
		{"system_node_id=slurm-a", "system_name and system_node_id must be supplied together"},
		{"page=0", "invalid page: must be at least 1"},
		{"page=10001", "invalid page: 10001 exceeds the maximum of 10000"},
		{"page_size=201", "invalid page_size: 201 exceeds the maximum of 200"},
		{"page_size=x", "invalid page_size: must be an integer between 1 and 200"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			query, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			_, err = module.Nodes(t.Context(), query)
			var failure *httpresponse.Error
			if !errors.As(err, &failure) || failure.Status != http.StatusBadRequest || !strings.HasPrefix(failure.Message, tt.wantMessage) {
				t.Fatalf("error = %v, want 400 starting with %q", err, tt.wantMessage)
			}
		})
	}
}

func serveAPINodes(t *testing.T, module *Module, logger *slog.Logger, target, accept string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	module.registerAPIRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewAllowAllAuthorizer()), logger)
	return httpresponsetest.Serve(t, mux, httptest.NewRequest(http.MethodGet, target, nil), accept)
}

func TestAPINodes(t *testing.T) {
	ctx := t.Context()
	store := NewNodeRegistryStore(dbtest.NewMaestroTestDB(t), nil)
	if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{{DatacenterNodeID: "node-a", Hostname: "host-a"}},
		SyncSource: SyncSourceDangerousInsert,
	}); err != nil {
		t.Fatal(err)
	}
	module := &Module{store: store}
	logger, logs := httpresponsetest.NewLogger(t)

	t.Run("page", func(t *testing.T) {
		rec := serveAPINodes(t, module, logger, "/api/v1/noderegistry/nodes?hostname=host-a", "")
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("status = %d, content type = %q, body = %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
		}
		var body struct {
			Data []struct {
				DatacenterNodeID string `json:"datacenter_node_id"`
				Sync             struct {
					Status string `json:"status"`
				} `json:"sync"`
			} `json:"data"`
			TotalCount int  `json:"total_count"`
			Page       int  `json:"page"`
			PageSize   int  `json:"page_size"`
			HasMore    bool `json:"has_more"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Data) != 1 || body.Data[0].DatacenterNodeID != "node-a" || body.Data[0].Sync.Status != "current" ||
			body.TotalCount != 1 || body.Page != 1 || body.PageSize != 100 || body.HasMore {
			t.Fatalf("body = %s", rec.Body.String())
		}
	})

	for _, accept := range []string{"", "application/json"} {
		asJSON := accept != ""
		t.Run("bad request as JSON "+strconv.FormatBool(asJSON), func(t *testing.T) {
			rec := serveAPINodes(t, module, logger, "/api/v1/noderegistry/nodes?sync_status=bogus", accept)
			httpresponsetest.AssertError(t, rec, http.StatusBadRequest,
				`invalid sync_status: "bogus" must be current, stale, unknown or any`, "", asJSON)
		})

		t.Run("malformed query string is a 400 without the cause as JSON "+strconv.FormatBool(asJSON), func(t *testing.T) {
			mark := logs.Mark()
			rec := serveAPINodes(t, module, logger, "/api/v1/noderegistry/nodes?hostname=%ZZ", accept)
			httpresponsetest.AssertError(t, rec, http.StatusBadRequest, "invalid query string", "", asJSON)
			httpresponsetest.AssertPrivate(t, logs, mark, "invalid URL escape", rec.Body.String())
		})

		t.Run("store failure is a 500 without the cause as JSON "+strconv.FormatBool(asJSON), func(t *testing.T) {
			rec := serveAPINodes(t, &Module{}, logger, "/api/v1/noderegistry/nodes", accept)
			httpresponsetest.AssertError(t, rec, http.StatusInternalServerError, "failed to list node registry records", "", asJSON)
		})
	}
}
