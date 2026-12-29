// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// SyncStatus represents the freshness of a node's identifiers
type SyncStatus string

const (
	SyncStatusCurrent SyncStatus = "current" // Identifiers are fresh/up-to-date
	SyncStatusStale   SyncStatus = "stale"   // Identifiers haven't been updated recently
	SyncStatusUnknown SyncStatus = "unknown" // Never been synced or status unclear
)

// IsValid checks if the SyncStatus is a valid value
func (ss SyncStatus) IsValid() bool {
	switch ss {
	case SyncStatusCurrent, SyncStatusStale, SyncStatusUnknown:
		return true
	default:
		return false
	}
}

// String returns the string representation
func (ss SyncStatus) String() string {
	return string(ss)
}

// Sync source constants
const (
	SyncSourceNodeRegistry    = "syncnoderegistry" // Authoritative sync from syncnoderegistry module that marks others as stale
	SyncSourceDangerousInsert = "dangerous_insert" // Manual insertion that doesn't affect others
)

// PopulateNodeRegistryScheduleID is the Temporal schedule ID for the populate_node_registry workflow.
const PopulateNodeRegistryScheduleID = "schedule_populate_node_registry"

// PopulateNodeRegistryWorkflowType is the Temporal workflow type name for the populate_node_registry workflow.
const PopulateNodeRegistryWorkflowType = "populate_node_registry"

// SyncInfo represents sync status information for a node
type SyncInfo struct {
	Status       SyncStatus `json:"status" toml:"status"`
	LastSyncedAt *time.Time `json:"last_synced_at,omitempty" toml:"last_synced_at"`
	SyncedBy     string     `json:"synced_by,omitempty" toml:"synced_by"`
}

func (s SyncInfo) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":         scriptrt.MakeStarValue("The sync status of the node", s.Status.String()),
		"last_synced_at": scriptrt.MakeStarValue("The last synced at", s.LastSyncedAt),
		"synced_by":      scriptrt.MakeStarValue("The sync source of the node", s.SyncedBy),
	}
}

// DatacenterNode represents a node in a datacenter
type DatacenterNode struct {
	TenantUUID       uuid.UUID                        `json:"tenant_uuid" toml:"tenant_uuid"`
	DatacenterNodeID string                           `json:"datacenter_node_id" toml:"datacenter_node_id"`
	ClusterID        string                           `json:"cluster_id" toml:"cluster_id"`
	Hostname         string                           `json:"hostname" toml:"hostname"`
	IP               netip.Addr                       `json:"ip" toml:"ip" swaggertype:"string"`
	UpdatedAt        time.Time                        `json:"updated_at" toml:"updated_at"`
	Identifiers      map[string]*SystemNodeIdentifier `json:"identifiers" toml:"identifiers"`
	Version          int                              `json:"version" toml:"version"`
	Tags             []string                         `json:"tags" toml:"tags"`
	Categories       []string                         `json:"categories" toml:"categories"`

	// Sync status information - track identifier freshness
	Sync SyncInfo `json:"sync" toml:"sync"`
}

func (d *DatacenterNode) Validate() error {
	// without the DatacenterNodeID, we can't identify the node
	if d.DatacenterNodeID == "" {
		return fmt.Errorf("DatacenterNodeID cannot be empty")
	}
	// an absence of a ClusterID usually means:
	// - the node is not part of a managed cluster (or)
	// - there is a bug in tagging this node appropriately
	if d.ClusterID == "" {
		return fmt.Errorf("ClusterID cannot be empty")
	}
	// a node without a hostname cannot be translated to/from a DatacenterNodeID
	// and thus the node becomes not useful
	if d.Hostname == "" {
		return fmt.Errorf("Hostname cannot be empty")
	}

	return nil
}

// Equal compares two DatacenterNode instances for equality based on DatacenterNodeID, ClusterID, Hostname, IP, Tags, and Categories.
// This is used to determine if a node has changed and requires a database update.
// Note: Sync status fields are deliberately excluded from equality comparison
// as they represent metadata about the node record, not the node data itself.
func (d *DatacenterNode) Equal(other *DatacenterNode) bool {
	if other == nil {
		return d == nil
	}

	// Compare basic fields directly
	if d.DatacenterNodeID != other.DatacenterNodeID ||
		d.ClusterID != other.ClusterID ||
		d.Hostname != other.Hostname ||
		d.IP != other.IP {
		return false
	}

	// Sort and compare tags for order-independent equality
	tags1 := slices.Clone(d.Tags)
	if tags1 != nil {
		slices.Sort(tags1)
	}

	tags2 := slices.Clone(other.Tags)
	if tags2 != nil {
		slices.Sort(tags2)
	}

	if !slices.Equal(tags1, tags2) {
		return false
	}

	// Sort and compare categories for order-independent equality
	cat1 := slices.Clone(d.Categories)
	if cat1 != nil {
		slices.Sort(cat1)
	}

	cat2 := slices.Clone(other.Categories)
	if cat2 != nil {
		slices.Sort(cat2)
	}

	return slices.Equal(cat1, cat2)
}

// IsSyncCurrent returns true if the node's identifiers are current
func (d *DatacenterNode) IsSyncCurrent() bool {
	return d.Sync.Status == SyncStatusCurrent
}

// IsSyncStale returns true if the node's identifiers are stale
func (d *DatacenterNode) IsSyncStale() bool {
	return d.Sync.Status == SyncStatusStale
}

func (d *DatacenterNode) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"datacenter_node_id": scriptrt.MakeStarValue("Node ID unique across the datacenter", d.DatacenterNodeID),
		"cluster_id":         scriptrt.MakeStarValue("BCM Cluster ID the node belongs to", d.ClusterID),
		"hostname":           scriptrt.MakeStarValue("Hostname of the node", d.Hostname),
		"ip":                 scriptrt.MakeStarValue("IP address of the node", d.IP.String()),
		"updated_at":         scriptrt.MakeStarValue("Last updated at", d.UpdatedAt),
		"identifiers":        scriptrt.MakeStarValue("System node identifiers for the node", d.Identifiers),
		"version":            scriptrt.MakeStarValue("Version of the record in the node registry", d.Version),
		"tags":               scriptrt.MakeStarValue("Tags associated with the node", d.Tags),
		"categories":         scriptrt.MakeStarValue("Categories associated with the node", d.Categories),
		"sync":               scriptrt.MakeStarValue("Sync status of the node", d.Sync),
	}
}

// SystemNodeIdentifier represents a system-specific identifier for a node
type SystemNodeIdentifier struct {
	DatacenterNodeID string    `json:"datacenter_node_id" toml:"datacenter_node_id"`
	SystemName       string    `json:"system_name" toml:"system_name"`
	SystemNodeID     string    `json:"system_node_id" toml:"system_node_id"`
	UpdatedAt        time.Time `json:"updated_at" toml:"updated_at"`
	Version          int       `json:"version" toml:"version"`
}

func (s *SystemNodeIdentifier) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"datacenter_node_id": scriptrt.MakeStarValue("The datacenter node ID", s.DatacenterNodeID),
		"system_name":        scriptrt.MakeStarValue("The system name", s.SystemName),
		"system_node_id":     scriptrt.MakeStarValue("The system node ID", s.SystemNodeID),
		"updated_at":         scriptrt.MakeStarValue("The last updated at", s.UpdatedAt),
		"version":            scriptrt.MakeStarValue("Version of the record in the node registry", s.Version),
	}
}

// NodeRegistry defines the interface for node operations
type NodeRegistry interface {
	GetNode(ctx workflow.Context, datacenterNodeID string) (*DatacenterNode, error)
	ListNodes(ctx workflow.Context, page int, pageSize int) ([]*DatacenterNode, error)
	GetNodeBySystemNodeID(ctx workflow.Context, clusterID, systemName, systemNodeID string) (*DatacenterNode, error)
	GetNodeByHostname(ctx workflow.Context, clusterID, hostname string) (*DatacenterNode, error)
	ListNodesWithFilters(ctx workflow.Context, args ListNodesWithFiltersArgs) (*ListNodesWithFiltersResult, error)
}

const (
	defaultSetNodeIdentifiersBatchSize = 500
	starlarkListNodesLegacyPageSize    = 4096
	starlarkListNodesPageSize          = 512
	starlarkListNodesPageSizeVersion   = "noderegistry_list_nodes_page_size_512"
)

type Module struct {
	pool            *pgxpool.Pool
	store           *NodeRegistryStore
	kg              knowledge.Graph
	config          *ModuleConfig
	entrypointStore store.Store

	// clusterID is the deployment cluster ID the loader resolved, see
	// modules.Config.ClusterID. It is empty for non-slurm deployments, where
	// the lookup queries skip cluster_id filtering and scope by tenant_uuid
	// alone.
	clusterID string

	getNodeByIDFn                         temporalutil.ExecuteActivityFunc[getNodeByIDArgs, getNodeByIDResult]
	setNodeIdentifiersFn                  temporalutil.ExecuteActivityFunc[SetNodeIdentifiersArgs, SetNodeIdentifiersResult]
	markAllCurrentNodesStale              temporalutil.ExecuteActivityFunc[markAllCurrentNodesStaleArgs, markAllCurrentNodesStaleResult]
	listNodesWithPaginationFn             temporalutil.ExecuteActivityFunc[listNodesWithPaginationArgs, listNodesWithPaginationResult]
	listNodeIDsFn                         temporalutil.ExecuteActivityFunc[listNodesWithPaginationArgs, listNodeIDsResult]
	getNodeByHostnameFn                   temporalutil.ExecuteActivityFunc[getNodeByHostnameArgs, getNodeByHostnameResult]
	getNodeBySystemNodeIDFn               temporalutil.ExecuteActivityFunc[getNodeBySystemNodeIDArgs, getNodeBySystemNodeIDResult]
	getNodesWithDuplicateClusterHostname  temporalutil.ExecuteActivityFunc[getConflictingNodesByClusterAndHostnameArgs, getConflictingNodesByClusterAndHostnameResult]
	getNodesWithDuplicateDatacenterNodeID temporalutil.ExecuteActivityFunc[getConflictingNodesByDatacenterNodeIDArgs, getConflictingNodesByDatacenterNodeIDResult]
	syncKnowledgeGraphFactsFn             temporalutil.ExecuteActivityFunc[syncKnowledgeGraphFactsArgs, syncKnowledgeGraphFactsResult]

	// Session-based atomic sync activities
	bufferNodesFn         temporalutil.ExecuteActivityFunc[BufferNodesArgs, BufferNodesResult]
	commitBufferedNodesFn temporalutil.ExecuteActivityFunc[CommitBufferedNodesArgs, CommitBufferedNodesResult]

	// Wait-for-update activities
	getPopulateNodeRegistryLastUpdateTimeFn temporalutil.ExecuteActivityFunc[getPopulateNodeRegistryLastUpdateTimeArgs, getPopulateNodeRegistryLastUpdateTimeResult]
	pollUntilUpdatedAfterFn                 temporalutil.ExecuteActivityFunc[pollUntilUpdatedAfterArgs, pollUntilUpdatedAfterResult]
}

const (
	MetricNodeRegistryEmptySystemNodeIDTotal = "maestro_noderegistry_empty_system_node_id_total"
)

func NewModule(w worker.Worker, pool *pgxpool.Pool, metrics *metrics.Module, entrypoints store.Store, kg knowledge.Graph, config *ModuleConfig, clusterID string, syncRunBuffers *SyncRunBuffers, tenantWorkflowExecutor *workflowexec.TenantExecutor) (*Module, error) {
	if config == nil {
		config = &ModuleConfig{}
	}
	ns := newNodeRegistryStore(pool, metrics, syncRunBuffers)
	nm := &Module{pool: pool, store: ns, kg: kg, config: config, entrypointStore: entrypoints, clusterID: clusterID}

	nm.getNodeByIDFn = temporalutil.RegisterActivity(w, "noderegistry", "get_node_by_id", ns.getNodeByID, temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		MaximumAttempts: 1,
	}))
	nm.setNodeIdentifiersFn = temporalutil.RegisterActivity(w, "noderegistry", "set_node_identifiers", ns.SetNodeIdentifiers, temporalutil.DefaultFastTimeout)
	nm.markAllCurrentNodesStale = temporalutil.RegisterActivity(w, "noderegistry", "mark_all_current_nodes_stale", ns.markAllCurrentNodesStale, temporalutil.DefaultFastTimeout)
	nm.listNodesWithPaginationFn = temporalutil.RegisterActivity(w, "noderegistry", "list_nodes", ns.listNodesWithPagination, temporalutil.DefaultFastTimeout)
	nm.listNodeIDsFn = temporalutil.RegisterActivity(w, "noderegistry", "list_node_ids", ns.listNodeIDs, temporalutil.DefaultFastTimeout)
	nm.getNodeByHostnameFn = temporalutil.RegisterActivity(w, "noderegistry", "get_node_by_hostname", ns.getNodeByHostname, temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		MaximumAttempts: 1,
	}))
	nm.getNodeBySystemNodeIDFn = temporalutil.RegisterActivity(w, "noderegistry", "get_node_by_system_node_id", ns.getNodeBySystemNodeID, temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		MaximumAttempts: 1,
	}))
	nm.getNodesWithDuplicateClusterHostname = temporalutil.RegisterActivity(w, "noderegistry", "get_conflicting_nodes_by_cluster_hostname", ns.getConflictingNodesByClusterAndHostname, temporalutil.DefaultFastTimeout)
	nm.getNodesWithDuplicateDatacenterNodeID = temporalutil.RegisterActivity(w, "noderegistry", "get_conflicting_datacenter_nodes", ns.getConflictingNodesByDatacenterNodeID, temporalutil.DefaultFastTimeout)

	nm.bufferNodesFn = temporalutil.RegisterActivity(w, "noderegistry", "buffer_nodes", ns.BufferNodes, temporalutil.DefaultFastTimeout)
	nm.commitBufferedNodesFn = temporalutil.RegisterActivity(w, "noderegistry", "commit_buffered_nodes", ns.CommitBufferedNodes, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 3 * time.Hour,
	})

	uwa := &activities{tenantWorkflowExecutor: workflowexec.MustTenantExecutor(tenantWorkflowExecutor)}
	nm.getPopulateNodeRegistryLastUpdateTimeFn = temporalutil.RegisterActivity(w, "noderegistry", "get_last_update_time", uwa.getPopulateNodeRegistryLastUpdateTime, temporalutil.DefaultFastTimeout)

	// ScheduleToCloseTimeout is set to 30 days for pollUntilUpdatedAfterFn because it could take a while for the node registry to update if there is an operational incident.
	nm.pollUntilUpdatedAfterFn = temporalutil.RegisterActivity(w, "noderegistry", "poll_until_updated_after", uwa.pollUntilUpdatedAfter, temporalutil.Timeout{
		StartToClose:    5 * time.Minute,
		ScheduleToClose: 30 * 24 * time.Hour,
	}, temporalutil.WithQuickPollingRetryPolicy())

	ns.metrics.DefineIntCounter(MetricNodeRegistryEmptySystemNodeIDTotal, "The total number of times a systemNodeID is empty in setNodeIdentifiers")

	if kg != nil && config.EnableKnowledgeGraphSync {
		nm.syncKnowledgeGraphFactsFn = temporalutil.RegisterActivity(
			w, "noderegistry", "sync_knowledge_graph_facts",
			func(ctx context.Context, args syncKnowledgeGraphFactsArgs) (*syncKnowledgeGraphFactsResult, error) {
				return syncKnowledgeGraphFacts(ctx, ns, kg, args)
			},
			temporalutil.Timeout{StartToClose: 3 * time.Minute},
		)
		w.RegisterWorkflow(KnowledgeGraphSyncWorkflowName, nm.syncKnowledgeGraphWorkflow)
	}

	return nm, nil
}

func (n *Module) ListCategoryNamesCtx(ctx context.Context) ([]string, error) {
	if n.store == nil {
		return []string{}, fmt.Errorf("node registry store is not initialized")
	}
	return n.store.getCategoryNames(ctx)
}

func (n *Module) Doc() string {
	return "This module provides functionality for interacting with the node registry."
}

func (n *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A datacenter node object.", &DatacenterNode{}),
		scriptrt.MakeStarType("A datacenter node sync info object.", &SyncInfo{}),
		scriptrt.MakeStarType("A system node identifier object.", &SystemNodeIdentifier{}),
	}
}

// Shared by the usage counter and the run-scoped trace so their labels never drift.
const (
	listNodesClusterIDFilterFunction       = "noderegistry.list_nodes.cluster_id_filter"
	listNodesExactClusterIDsFilterFunction = "noderegistry.list_nodes.exact_cluster_ids_filter"
)

// recordListNodesClusterIDFilterUsage emits the cluster_id sunset counter for
// list_nodes' two Optional filter args (Track A gate before callers drop them).
func (n *Module) recordListNodesClusterIDFilterUsage(clusterIDFilter string, exactClusterIDsFilter []string) {
	telemetry.RecordClusterIDUsageWorkflow(listNodesClusterIDFilterFunction, clusterIDFilter)
	exactClusterIDsToken := ""
	if len(exactClusterIDsFilter) > 0 {
		exactClusterIDsToken = strings.Join(exactClusterIDsFilter, ",")
	}
	telemetry.RecordClusterIDUsageWorkflow(listNodesExactClusterIDsFilterFunction, exactClusterIDsToken)
}

func (n *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_node": scriptrt.MakeStarFn(
			"Get a node by its datacenter node ID.",
			[]scriptrt.Param{
				{Name: "datacenter_node_id", Doc: "The datacenter node ID of the node."},
			},
			[]scriptrt.Return{
				{Name: "datacenter_node", Doc: "The datacenter node object."},
			},
			func(ctx workflow.Context, datacenterNodeID string) (*DatacenterNode, error) {
				node, err := n.GetNode(ctx, datacenterNodeID)
				if err != nil {
					if strings.Contains(err.Error(), "no rows in result set") {
						return nil, nil
					}
					return nil, err
				}
				return node, nil
			},
		),
		"list_nodes": scriptrt.MakeStarFn(
			"List all nodes in the node registry.",
			[]scriptrt.Param{
				{Name: "datacenter_node_id", Doc: "Filter by datacenter node ID.", Optional: true, Default: ""},
				{Name: "cluster_id", Doc: "Filter by cluster ID.", Optional: true, Default: ""},
				{Name: "hostname", Doc: "Filter by hostname.", Optional: true, Default: ""},
				{Name: "sync_status", Doc: fmt.Sprintf("Filter by sync status ('%s', '%s', '%s').", SyncStatusCurrent, SyncStatusStale, SyncStatusUnknown), Optional: true, Default: ""},
				{Name: "exact_datacenter_node_ids", Doc: "Filter by exact list of datacenter node IDs.", Optional: true, Default: []string{}},
				{Name: "exact_cluster_ids", Doc: "Filter by exact list of cluster IDs.", Optional: true, Default: []string{}},
				{Name: "exact_hostnames", Doc: "Filter by exact list of hostnames.", Optional: true, Default: []string{}},
				{Name: "exact_tags", Doc: "Filter by list of tags.", Optional: true, Default: []string{}},
				{Name: "exact_categories", Doc: "Filter by list of categories (OR logic — nodes matching any of the specified categories are returned).", Optional: true, Default: []string{}},
			},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "Iterator over the list of datacenter node objects."},
			},
			func(t *starlark.Thread, datacenterNodeID, clusterID, hostname, syncStatusStr string, exactDatacenterNodeIDs, exactClusterIDs, exactHostnames, exactTags, exactCategories []string) (*scriptrt.ListIterator[*DatacenterNode], error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("cannot call list_nodes from outside temporal workflow")
				}

				// Record before the thread fallback below overwrites these, so the
				// gate measures what callers actually pass.
				n.recordListNodesClusterIDFilterUsage(clusterID, exactClusterIDs)
				if clusterID != "" {
					s.Runtime().LogClusterIDFilterUsage(ctx, listNodesClusterIDFilterFunction, clusterID)
				}
				if len(exactClusterIDs) > 0 {
					s.Runtime().LogClusterIDFilterUsage(ctx, listNodesExactClusterIDsFilterFunction, strings.Join(exactClusterIDs, ","))
				}

				var syncStatus SyncStatus
				if syncStatusStr != "" {
					syncStatus = SyncStatus(syncStatusStr)
					if !syncStatus.IsValid() {
						return nil, fmt.Errorf("invalid sync status: %s. Valid values: %s, %s, %s", syncStatusStr, SyncStatusCurrent, SyncStatusStale, SyncStatusUnknown)
					}
				}

				// If user doesn't provide a cluster ID, try to use the cluster ID from the thread
				if clusterID == "" {
					clusterID = scriptrt.ClusterID(t)
				}
				var seq iter.Seq[*DatacenterNode] = func(yield func(*DatacenterNode) bool) {
					pageSize := starlarkListNodesPageSize
					if workflow.GetVersion(ctx, starlarkListNodesPageSizeVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
						pageSize = starlarkListNodesLegacyPageSize
					}
					var fetched int // Track total yielded since we don't accumulate in a slice

					for page := 1; ; page++ {
						res, err := n.listNodesWithPaginationFn(ctx, listNodesWithPaginationArgs{
							Page:                          page,
							PageSize:                      pageSize,
							PartialDatacenterNodeIDFilter: datacenterNodeID,
							PartialClusterIDFilter:        clusterID,
							PartialHostnameFilter:         hostname,
							SyncStatus:                    syncStatus,
							ExactDatacenterNodeIDsFilter:  exactDatacenterNodeIDs,
							ExactClusterIDs:               exactClusterIDs,
							ExactHostnamesFilter:          exactHostnames,
							ExactTags:                     exactTags,
							ExactCategories:               exactCategories,
						}).Get(ctx)
						if err != nil {
							l.Error("failed to get paginated nodes", "page", page, "page_size", pageSize, "error", err)
							panic(fmt.Errorf("failed to get paginated nodes for page %d with page size %d: %w", page, pageSize, err))
						}
						for _, node := range res.Nodes {
							if !yield(node) {
								return
							}
						}
						fetched += len(res.Nodes)
						// Break if we've fetched all nodes, or if no more results are returned
						if fetched >= res.Total || len(res.Nodes) == 0 {
							break
						}
					}
				}

				return scriptrt.NewListIterator(seq), nil
			},
		),
		"get_node_by_hostname": scriptrt.MakeStarFn(
			"Get a node by its hostname.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated and ignored; the deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "hostname", Doc: "The hostname of the node."},
			},
			[]scriptrt.Return{
				{Name: "datacenter_node", Doc: "The datacenter node object."},
			},
			func(ctx workflow.Context, hostname string) (*DatacenterNode, error) {
				node, err := n.GetNodeByHostname(ctx, n.clusterID, hostname)
				if err != nil {
					if strings.Contains(err.Error(), "no rows in result set") {
						return nil, nil
					}
					return nil, err
				}
				return node, nil
			},
		),
		"get_node_by_system_node_id": scriptrt.MakeStarFn(
			"Get a node by its system node ID.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated and ignored; the deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "system_name", Doc: "The system name of the node."},
				{Name: "system_node_id", Doc: "The system node ID of the node."},
			},
			[]scriptrt.Return{
				{Name: "datacenter_node", Doc: "The datacenter node object."},
			},
			func(ctx workflow.Context, systemName, systemNodeID string) (*DatacenterNode, error) {
				node, err := n.GetNodeBySystemNodeID(ctx, n.clusterID, systemName, systemNodeID)
				if err != nil {
					if strings.Contains(err.Error(), "no rows in result set") {
						return nil, nil
					}
					return nil, err
				}
				return node, nil
			},
		),
		"get_nodes_with_duplicate_cluster_hostname": scriptrt.MakeStarFn(
			"Get all nodes that have multiple datacenter node IDs for the same cluster ID and hostname.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "The list of conflicting nodes."},
			},
			n.GetNodesWithDuplicateClusterHostname,
		),
		"get_nodes_with_duplicate_datacenter_node_id": scriptrt.MakeStarFn(
			"Get all nodes that have multiple cluster IDs or hostnames for the same datacenter node ID.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "The list of conflicting nodes."},
			},
			n.GetNodesWithDuplicateDatacenterNodeID,
		),
		"wait_for_noderegistry_update": scriptrt.MakeStarFn(
			"Wait for the node registry to complete a full sync cycle (populate_node_registry workflow).",
			[]scriptrt.Param{},
			[]scriptrt.Return{},
			func(ctx workflow.Context) error {
				return n.WaitForNodeRegistryUpdate(ctx)
			},
		),
	}
}

func (n *Module) GetNodesWithDuplicateClusterHostname(ctx workflow.Context) ([]*DatacenterNode, error) {
	result, err := n.getNodesWithDuplicateClusterHostname(ctx, getConflictingNodesByClusterAndHostnameArgs{}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return result.ConflictingNodes, nil
}

func (n *Module) GetNodesWithDuplicateDatacenterNodeID(ctx workflow.Context) ([]*DatacenterNode, error) {
	result, err := n.getNodesWithDuplicateDatacenterNodeID(ctx, getConflictingNodesByDatacenterNodeIDArgs{}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return result.ConflictingNodes, nil
}

func (n *Module) GetNode(ctx workflow.Context, datacenterNodeID string) (*DatacenterNode, error) {
	node, err := n.getNodeByIDFn(ctx, getNodeByIDArgs{DatacenterNodeID: datacenterNodeID}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return node.DatacenterNode, nil
}

// ErrNodeNotFound reports that the tenant has no node with the requested ID.
var ErrNodeNotFound = errors.New("node not found in noderegistry")

// GetNodeCtx reads the tenant's latest node record directly for callers already
// executing in an activity, where scheduling another activity is unnecessary.
func (n *Module) GetNodeCtx(ctx context.Context, datacenterNodeID string) (*DatacenterNode, error) {
	result, err := n.store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: datacenterNodeID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: datacenter node ID %s", ErrNodeNotFound, datacenterNodeID)
	}
	if err != nil {
		return nil, fmt.Errorf("get node by ID: %w", err)
	}
	return result.DatacenterNode, nil
}

func (n *Module) ListNodes(ctx workflow.Context, page, pageSize int) ([]*DatacenterNode, error) {
	result, err := n.listNodesWithPaginationFn(ctx, listNodesWithPaginationArgs{Page: page, PageSize: pageSize}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return result.Nodes, nil
}

// ListNodesWithFiltersArgs represents arguments for filtering nodes with optional tags, sync status, cluster IDs, and hostnames with pagination
type ListNodesWithFiltersArgs struct {
	// Tags is a slice of tags to filter by. If empty, no tag filtering is applied.
	// Nodes must have ALL specified tags to match (AND logic).
	Tags []string
	// Categories is a slice of categories to filter by. If empty, no category filtering is applied.
	// Nodes must have AT LEAST ONE of the specified categories to match (OR logic).
	Categories []string
	// SyncStatus filters nodes by their sync status. If empty, no sync status filtering is applied.
	SyncStatus SyncStatus
	// ClusterIDs is a slice of cluster IDs to filter by. If empty, no cluster filtering is applied.
	ClusterIDs []string
	// ExactHostnamesFilter restricts results to nodes whose hostname is in this list (exact match). If empty, no hostname filtering is applied.
	ExactHostnamesFilter []string
	// ExactDatacenterNodeIDsFilter restricts results to nodes whose datacenter_node_id is in this list (exact match). If empty, no datacenter node ID filtering is applied.
	ExactDatacenterNodeIDsFilter []string
	// SystemIdentifierFilter restricts results to nodes carrying one of the given
	// system node IDs under the named system (exact match). A zero value applies
	// no identifier filtering.
	SystemIdentifierFilter SystemIdentifierFilter
	// Page is the page number (1-based). Must be >= 1.
	Page int
	// PageSize is the number of nodes per page. Must be >= 1.
	PageSize int
	// Randomize determines whether to return nodes in random order instead of ordered by datacenter_node_id
	Randomize bool
	// SortByHostname orders nodes by hostname instead of datacenter_node_id. Randomize takes precedence.
	SortByHostname bool
}

// SystemIdentifierFilter selects nodes by their identifier under one system,
// e.g. system "nico" and the NICo machine IDs. Both parts must be set for the
// filter to apply.
type SystemIdentifierFilter struct {
	SystemName         string
	ExactSystemNodeIDs []string
}

// Empty reports whether the filter applies no filtering. The store and every
// mock share this predicate so they cannot drift on when the filter is active.
func (f SystemIdentifierFilter) Empty() bool {
	return f.SystemName == "" || len(f.ExactSystemNodeIDs) == 0
}

type ListNodesWithFiltersResult struct {
	Nodes []*DatacenterNode
	Total int
}

func (n *Module) ListNodesWithFilters(ctx workflow.Context, args ListNodesWithFiltersArgs) (*ListNodesWithFiltersResult, error) {
	result, err := n.listNodesWithPaginationFn(ctx, listNodesWithPaginationArgs{
		Page:                         args.Page,
		PageSize:                     args.PageSize,
		ExactTags:                    args.Tags,
		ExactCategories:              args.Categories,
		SyncStatus:                   args.SyncStatus,
		ExactClusterIDs:              args.ClusterIDs,
		ExactHostnamesFilter:         args.ExactHostnamesFilter,
		ExactDatacenterNodeIDsFilter: args.ExactDatacenterNodeIDsFilter,
		SystemIdentifierFilter:       args.SystemIdentifierFilter,
		Randomize:                    args.Randomize,
		SortByHostname:               args.SortByHostname,
	}).Get(ctx)
	if err != nil {
		return &ListNodesWithFiltersResult{}, err
	}
	return &ListNodesWithFiltersResult{
		Nodes: result.Nodes,
		Total: result.Total,
	}, nil
}

// ListNodeIDsArgs selects the rows of one page of ListNodeIDs: the current
// rows among the exact hostnames when SyncStatus and ExactHostnamesFilter say so
type ListNodeIDsArgs struct {
	// ExactHostnamesFilter restricts results to nodes whose hostname is in this list (exact match). If empty, no hostname filtering is applied.
	ExactHostnamesFilter []string
	// SyncStatus filters nodes by their sync status. If empty, no sync status filtering is applied.
	SyncStatus SyncStatus
	// Page is the page number (1-based). Must be >= 1.
	Page int
	// PageSize is the number of nodes per page. Must be >= 1.
	PageSize int
}

// ListNodeIDs is ListNodesWithFilters answering only each node's hostname and
// datacenter node ID, so a lookup over many hostnames stays small in
// workflow history
func (n *Module) ListNodeIDs(ctx workflow.Context, args ListNodeIDsArgs) ([]HostnameNodeID, error) {
	result, err := n.listNodeIDsFn(ctx, listNodesWithPaginationArgs{
		Page:                 args.Page,
		PageSize:             args.PageSize,
		SyncStatus:           args.SyncStatus,
		ExactHostnamesFilter: args.ExactHostnamesFilter,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return result.Nodes, nil
}

// ListNodesWithFiltersCtx is like ListNodesWithFilters but takes context.Context for use in activities.
func (n *Module) ListNodesWithFiltersCtx(ctx context.Context, args ListNodesWithFiltersArgs) (*ListNodesWithFiltersResult, error) {
	if n.store == nil {
		return nil, fmt.Errorf("node registry store is not initialized")
	}
	result, err := n.store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{
		Page:                         args.Page,
		PageSize:                     args.PageSize,
		ExactTags:                    args.Tags,
		ExactCategories:              args.Categories,
		SyncStatus:                   args.SyncStatus,
		ExactClusterIDs:              args.ClusterIDs,
		ExactHostnamesFilter:         args.ExactHostnamesFilter,
		ExactDatacenterNodeIDsFilter: args.ExactDatacenterNodeIDsFilter,
		SystemIdentifierFilter:       args.SystemIdentifierFilter,
		Randomize:                    args.Randomize,
		SortByHostname:               args.SortByHostname,
	})
	if err != nil {
		return &ListNodesWithFiltersResult{}, err
	}
	return &ListNodesWithFiltersResult{
		Nodes: result.Nodes,
		Total: result.Total,
	}, nil
}

func (n *Module) GetNodeBySystemNodeID(ctx workflow.Context, clusterID, systemName, systemNodeID string) (*DatacenterNode, error) {
	result, err := n.getNodeBySystemNodeIDFn(ctx, getNodeBySystemNodeIDArgs{ClusterID: clusterID, SystemName: systemName, SystemNodeID: systemNodeID}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return result.DatacenterNode, nil
}

func (n *Module) GetNodeByHostname(ctx workflow.Context, clusterID, hostname string) (*DatacenterNode, error) {
	result, err := n.getNodeByHostnameFn(ctx, getNodeByHostnameArgs{ClusterID: clusterID, Hostname: hostname}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return result.DatacenterNode, nil
}

// GetNodeByHostnameCtx is like GetNodeByHostname but takes a context.Context for use in activities.
func (n *Module) GetNodeByHostnameCtx(ctx context.Context, clusterID, hostname string) (*DatacenterNode, error) {
	result, err := n.store.getNodeByHostname(ctx, getNodeByHostnameArgs{ClusterID: clusterID, Hostname: hostname})
	if err != nil {
		return nil, fmt.Errorf("failed to get node by hostname: %w", err)
	}
	return result.DatacenterNode, nil
}

type SetNodeIdentifiersModuleArgs struct {
	Nodes      []*DatacenterNode
	SyncSource string // Source of the sync operation (syncnoderegistry, dangerous_insert etc.)
	BatchSize  int    // Number of nodes per batch. If 0, defaultSetNodeIdentifiersBatchSize is used.
}

// SetNodeIdentifiers sets node identifiers in batches to avoid exceeding Temporal's
// activity payload size limit (2MB).
//
// When EnableAtomicSync is true, batches are buffered in worker-local memory via a
// Temporal session and committed in a single pgx.Tx, guaranteeing the DB is never
// left in a partially-synced state.
//
// When EnableAtomicSync is false (default), each batch is written in its own
// transaction after marking all current nodes as stale upfront.
func (n *Module) SetNodeIdentifiers(ctx workflow.Context, args SetNodeIdentifiersModuleArgs) error {
	if len(args.Nodes) == 0 {
		return nil
	}

	batchSize := args.BatchSize
	if batchSize <= 0 {
		batchSize = defaultSetNodeIdentifiersBatchSize
	}

	if n.config != nil && n.config.EnableAtomicSync {
		return n.setNodeIdentifiersAtomic(ctx, args.Nodes, args.SyncSource, batchSize)
	}
	return n.setNodeIdentifiersBatched(ctx, args.Nodes, args.SyncSource, batchSize)
}

func (n *Module) setNodeIdentifiersAtomic(ctx workflow.Context, nodes []*DatacenterNode, syncSource string, batchSize int) error {
	sessCtx, err := workflow.CreateSession(ctx, &workflow.SessionOptions{
		CreationTimeout:  time.Minute,
		ExecutionTimeout: 30 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("failed to create session: %w", err)
	}
	defer workflow.CompleteSession(sessCtx)

	syncRunID := workflow.GetInfo(ctx).WorkflowExecution.RunID
	batchIndex := 0

	for i := 0; i < len(nodes); i += batchSize {
		end := i + batchSize
		if end > len(nodes) {
			end = len(nodes)
		}

		batch := nodes[i:end]
		_, batchErr := n.bufferNodesFn(sessCtx, BufferNodesArgs{
			SyncRunID:  syncRunID,
			BatchIndex: batchIndex,
			Nodes:      batch,
		}).Get(sessCtx)
		if batchErr != nil {
			return fmt.Errorf("failed to buffer nodes batch %d-%d: %w", i, end, batchErr)
		}
		batchIndex++
	}

	_, commitErr := n.commitBufferedNodesFn(sessCtx, CommitBufferedNodesArgs{
		SyncRunID:  syncRunID,
		SyncSource: syncSource,
	}).Get(sessCtx)
	if commitErr != nil {
		return fmt.Errorf("failed to commit buffered nodes: %w", commitErr)
	}

	return nil
}

func (n *Module) setNodeIdentifiersBatched(ctx workflow.Context, nodes []*DatacenterNode, syncSource string, batchSize int) error {
	if syncSource == SyncSourceNodeRegistry {
		_, err := n.markAllCurrentNodesStale(ctx, markAllCurrentNodesStaleArgs{}).Get(ctx)
		if err != nil {
			return fmt.Errorf("failed to mark all current nodes as stale: %w", err)
		}
	}

	for i := 0; i < len(nodes); i += batchSize {
		end := i + batchSize
		if end > len(nodes) {
			end = len(nodes)
		}

		batch := nodes[i:end]
		_, batchErr := n.setNodeIdentifiersFn(ctx, SetNodeIdentifiersArgs{
			Nodes:      batch,
			SyncSource: syncSource,
		}).Get(ctx)
		if batchErr != nil {
			return fmt.Errorf("failed to set node identifiers batch %d-%d: %w", i, end, batchErr)
		}
	}

	return nil
}

// WaitForNodeRegistryUpdate waits for the populate_node_registry workflow to complete a full run.
// It checks the Temporal schedule's recent actions to find completed workflow executions,
// then polls until a new completed execution appears with a CloseTime after the current latest.
func (n *Module) WaitForNodeRegistryUpdate(ctx workflow.Context) error {
	// Get the latest completed update time
	result, err := n.getPopulateNodeRegistryLastUpdateTimeFn(ctx, getPopulateNodeRegistryLastUpdateTimeArgs{}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to get last update time: %w", err)
	}

	// Wait for a new update after this time
	_, err = n.pollUntilUpdatedAfterFn(ctx, pollUntilUpdatedAfterArgs{
		MinimumTime: result.LastUpdateTime,
	}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed waiting for node registry update: %w", err)
	}

	return nil
}
