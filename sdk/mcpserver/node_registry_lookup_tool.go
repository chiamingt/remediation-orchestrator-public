// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

type nodeRegistryReader interface {
	GetNodeCtx(context.Context, string) (*noderegistry.DatacenterNode, error)
	GetNodeByHostnameCtx(context.Context, string, string) (*noderegistry.DatacenterNode, error)
	Nodes(context.Context, url.Values) (noderegistry.NodesPage, error)
	ListNodesWithFiltersCtx(context.Context, noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error)
}

var nodeRegistryLookupTool = &mcp.Tool{
	Name:        "node_registry_lookup",
	Description: "Get the latest matching node registry record, including system identifiers and sync status. Supply exactly one of hostname, datacenter_node_id, or the pair system_name and system_node_id.",
}

type nodeRegistryLookupParams struct {
	Hostname         string `json:"hostname,omitempty" jsonschema:"Hostname to look up. Supply exactly one identifier."`
	DatacenterNodeID string `json:"datacenter_node_id,omitempty" jsonschema:"Datacenter node ID to look up. Supply exactly one identifier."`
	SystemName       string `json:"system_name,omitempty" jsonschema:"Name of the system that assigned the ID. Requires system_node_id."`
	SystemNodeID     string `json:"system_node_id,omitempty" jsonschema:"Latest node ID in that system. Requires system_name."`
}

func (p *nodeRegistryLookupParams) hasHostnameOnly() bool {
	return p.Hostname != "" && p.DatacenterNodeID == "" && p.SystemName == "" && p.SystemNodeID == ""
}

func (p *nodeRegistryLookupParams) hasDatacenterNodeIDOnly() bool {
	return p.DatacenterNodeID != "" && p.Hostname == "" && p.SystemName == "" && p.SystemNodeID == ""
}

func (p *nodeRegistryLookupParams) hasSystemIdentifierOnly() bool {
	return p.SystemName != "" && p.SystemNodeID != "" && p.Hostname == "" && p.DatacenterNodeID == ""
}

func handleNodeRegistryLookup(registry nodeRegistryReader) mcp.ToolHandlerFor[*nodeRegistryLookupParams, any] {
	return func(ctx context.Context, _ *mcp.CallToolRequest, params *nodeRegistryLookupParams) (*mcp.CallToolResult, any, error) {
		if params == nil {
			params = &nodeRegistryLookupParams{}
		}
		var node *noderegistry.DatacenterNode
		var err error
		switch {
		case params.hasHostnameOnly():
			node, err = registry.GetNodeByHostnameCtx(ctx, "", params.Hostname)
		case params.hasDatacenterNodeIDOnly():
			node, err = registry.GetNodeCtx(ctx, params.DatacenterNodeID)
		case params.hasSystemIdentifierOnly():
			node, err = lookupNodeBySystemIdentifier(ctx, registry, params.SystemName, params.SystemNodeID)
		default:
			return nil, nil, errors.New("provide exactly one of hostname, datacenter_node_id, or the pair system_name and system_node_id")
		}
		if err != nil {
			return nil, nil, err
		}
		return jsonToolResult(node)
	}
}

func lookupNodeBySystemIdentifier(ctx context.Context, registry nodeRegistryReader, systemName, systemNodeID string) (*noderegistry.DatacenterNode, error) {
	result, err := registry.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{
		SystemIdentifierFilter: noderegistry.SystemIdentifierFilter{
			SystemName:         systemName,
			ExactSystemNodeIDs: []string{systemNodeID},
		},
		// Bound the IDs in the error while Total still counts every match.
		Page:     1,
		PageSize: 10,
	})
	if err != nil {
		return nil, err
	}
	switch result.Total {
	case 0:
		return nil, fmt.Errorf("%w: system_name %q, system_node_id %q", noderegistry.ErrNodeNotFound, systemName, systemNodeID)
	case 1:
		return result.Nodes[0], nil
	default:
		ids := make([]string, len(result.Nodes))
		for i, node := range result.Nodes {
			ids[i] = node.DatacenterNodeID
		}
		if len(ids) < result.Total {
			return nil, fmt.Errorf("multiple nodes match system_name %q and system_node_id %q (showing %d of %d datacenter node IDs %q)", systemName, systemNodeID, len(ids), result.Total, ids)
		}
		return nil, fmt.Errorf("multiple nodes match system_name %q and system_node_id %q (datacenter node IDs %q)", systemName, systemNodeID, ids)
	}
}
