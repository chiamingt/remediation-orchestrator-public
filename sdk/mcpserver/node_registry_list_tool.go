// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"net/url"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var nodeRegistryListTool = &mcp.Tool{
	Name: "node_registry_list",
	Description: "Get the node registry records of the tenant, sorted by hostname. Each record has the system identifiers and the sync status of the node. " +
		"By default, the result has only the nodes that the most recent registry sync reported (sync_status \"current\"). " +
		"Set sync_status to \"any\" to also get the nodes that the most recent registry sync did not report (stale) and the nodes with no sync status (unknown). " +
		"Then the result has the current nodes first, sorted by hostname, and then the stale and unknown nodes, sorted by hostname. " +
		"The registry has only the nodes that the registry sync of the tenant reports. " +
		"If the result is empty and you supplied no filter, the registry sync possibly did not run on this tenant. " +
		"While a registry sync runs, the result for sync_status \"current\" can be incomplete." + validationPagingHint,
}

type nodeRegistryListParams struct {
	Hostname         []string `json:"hostname,omitempty" jsonschema:"Hostnames to include (exact match)."`
	DatacenterNodeID []string `json:"datacenter_node_id,omitempty" jsonschema:"Datacenter node IDs to include (exact match)."`
	SystemName       string   `json:"system_name,omitempty" jsonschema:"Name of the system that the system_node_id values come from, for example slurm. Supply it together with system_node_id."`
	SystemNodeID     []string `json:"system_node_id,omitempty" jsonschema:"IDs of nodes in the system that system_name identifies (exact match). Supply it together with system_name."`
	Tags             []string `json:"tags,omitempty" jsonschema:"Tags. A node matches when it has all of these tags."`
	Categories       []string `json:"categories,omitempty" jsonschema:"Categories. A node matches when it has one or more of these categories."`
	SyncStatus       string   `json:"sync_status,omitempty" jsonschema:"Sync status: current, stale, unknown or any. Default current. stale means that the most recent registry sync did not report the node."`
	Page             *int     `json:"page,omitempty" jsonschema:"Page number, from 1 to 10000. Default 1."`
	PageSize         *int     `json:"page_size,omitempty" jsonschema:"Number of nodes on one page, from 1 to 200. Default 100."`
}

// handleNodeRegistryList returns the MCP tool handler for node_registry_list.
// It reads the same data as GET /api/v1/noderegistry/nodes.
func handleNodeRegistryList(registry nodeRegistryReader) mcp.ToolHandlerFor[*nodeRegistryListParams, any] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, params *nodeRegistryListParams) (*mcp.CallToolResult, any, error) {
		if params == nil {
			params = &nodeRegistryListParams{}
		}
		query := url.Values{}
		if err := setListParams(query,
			listParam{"hostname", params.Hostname},
			listParam{"datacenter_node_id", params.DatacenterNodeID},
			listParam{"system_node_id", params.SystemNodeID},
			listParam{"tags", params.Tags},
			listParam{"categories", params.Categories},
		); err != nil {
			return nil, nil, err
		}
		setStringParam(query, "system_name", params.SystemName)
		setStringParam(query, "sync_status", params.SyncStatus)
		setIntParam(query, "page", params.Page)
		setIntParam(query, "page_size", params.PageSize)
		page, err := registry.Nodes(ctx, query)
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(page)
	}
}
