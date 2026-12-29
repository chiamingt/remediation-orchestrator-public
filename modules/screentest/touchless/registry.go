// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The registry wrapper: resolves hostnames to the durable node identities
// recorded rows key on
package touchless

import (
	"fmt"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

// registryReadChunkSize bounds one lookup call's traffic in both directions:
// the hostname filter rides in the request and the registry echoes a row per
// hostname back
const registryReadChunkSize = 512

// noderegistryModule is the slice of the node registry the wrapper reads
type noderegistryModule interface {
	ListNodeIDs(ctx workflow.Context, args noderegistry.ListNodeIDsArgs) ([]noderegistry.HostnameNodeID, error)
}

// registryLookup implements NodeRegistryCapability over the node registry
type registryLookup struct {
	registry noderegistryModule
}

var _ NodeRegistryCapability = (*registryLookup)(nil)

func newRegistryLookup(module noderegistryModule) *registryLookup {
	return &registryLookup{registry: module}
}

// LookupNodeIDs reports a hostname the registry has no identity for by
// absence, never by error: unregistered nodes are ordinary discovery traffic.
// Two rows claiming one hostname with different identities do error — the
// caller keys recorded evidence on the answer, and evidence must never be
// keyed on a guess
func (r *registryLookup) LookupNodeIDs(ctx workflow.Context, hostnames []string) (map[string]string, error) {
	out := make(map[string]string, len(hostnames))
	for chunk := range slices.Chunk(hostnames, registryReadChunkSize) {
		for page := 1; ; page++ {
			// current rows only: this lookup keys durable evidence, so a
			// stale mapping must read as unregistered, never resolve to a
			// departed node — and the evidence read resolves current-only,
			// so anything softer would let discovery and evidence disagree
			// about one hostname's identity within a tick. The cost is a
			// possible one-tick blip while a registry sync replaces rows
			// (display reads deliberately choose the opposite trade)
			rows, err := r.readCurrentIDs(ctx, chunk, page)
			if err != nil {
				return nil, fmt.Errorf("look up %d hostnames in the node registry: %w", len(chunk), err)
			}
			for _, row := range rows {
				if strings.TrimSpace(row.DatacenterNodeID) == "" {
					// a row without an identity cannot key evidence, so it
					// answers as unregistered — absence is not silence:
					// discovery turns every absent hostname into the
					// unregistered-nodes condition
					continue
				}
				if existingID, taken := out[row.Hostname]; taken && existingID != row.DatacenterNodeID {
					return nil, fmt.Errorf("registry maps hostname %s to node ids %s and %s; refusing ambiguous identity", row.Hostname, existingID, row.DatacenterNodeID)
				}
				out[row.Hostname] = row.DatacenterNodeID
			}
			if len(rows) < registryReadChunkSize {
				break
			}
		}
	}
	return out, nil
}

func (r *registryLookup) readCurrentIDs(ctx workflow.Context, hostnames []string, page int) ([]noderegistry.HostnameNodeID, error) {
	return r.registry.ListNodeIDs(ctx, noderegistry.ListNodeIDsArgs{
		ExactHostnamesFilter: hostnames,
		SyncStatus:           noderegistry.SyncStatusCurrent,
		Page:                 page,
		PageSize:             registryReadChunkSize,
	})
}
