// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type NodeRegistryStore struct {
	pool           *pgxpool.Pool
	metrics        *metrics.Module
	syncRunBuffers *SyncRunBuffers
}

// SyncRunBuffers owns worker-local session state for atomic Node Registry syncs.
// Dynamic module instances on the same Temporal worker share one owner so
// session-pinned activities can exchange buffered pages.
type SyncRunBuffers struct {
	buffers sync.Map // syncRunBufferKey -> *syncRunBuffer
}

type syncRunBufferKey struct {
	tenantUUID string
	syncRunID  string
}

// syncRunBuffer holds per-batch node slices for one workflow run. Batches are keyed by
// index so Temporal activity retries replace rather than duplicate a batch.
type syncRunBuffer struct {
	mu      sync.Mutex
	batches map[int][]*DatacenterNode
}

// NewSyncRunBuffers creates an empty owner for worker-local atomic-sync buffers.
func NewSyncRunBuffers() *SyncRunBuffers {
	return &SyncRunBuffers{}
}

func NewNodeRegistryStore(pool *pgxpool.Pool, metrics *metrics.Module) *NodeRegistryStore {
	return newNodeRegistryStore(pool, metrics, nil)
}

func newNodeRegistryStore(pool *pgxpool.Pool, metrics *metrics.Module, syncRunBuffers *SyncRunBuffers) *NodeRegistryStore {
	if syncRunBuffers == nil {
		syncRunBuffers = NewSyncRunBuffers()
	}
	return &NodeRegistryStore{
		pool:           pool,
		metrics:        metrics,
		syncRunBuffers: syncRunBuffers,
	}
}

// rowToDatacenterNode converts a pgx.CollectableRow to a DatacenterNode. It is used by all of the functions below.
func (nrs *NodeRegistryStore) rowToDatacenterNode(row pgx.CollectableRow) (*DatacenterNode, error) {
	node := &DatacenterNode{
		Identifiers: make(map[string]*SystemNodeIdentifier),
	}

	var identifiersJson []byte
	var syncStatusStr *string
	var lastSyncedAt *time.Time
	var syncedBy *string

	err := row.Scan(
		&node.TenantUUID,
		&node.DatacenterNodeID,
		&node.ClusterID,
		&node.Hostname,
		&node.IP,
		&node.UpdatedAt,
		&node.Version,
		&identifiersJson,
		&node.Tags,
		&syncStatusStr,   // New sync status field
		&lastSyncedAt,    // New last synced at field
		&syncedBy,        // New synced by field
		&node.Categories, // New categories field
	)
	if err == nil {
		// Handle sync status fields
		if syncStatusStr != nil {
			node.Sync.Status = SyncStatus(*syncStatusStr)
		} else {
			node.Sync.Status = SyncStatusUnknown
		}

		node.Sync.LastSyncedAt = lastSyncedAt

		if syncedBy != nil {
			node.Sync.SyncedBy = *syncedBy
		}

		// Handle identifiers JSON
		var identifiers map[string]struct {
			DatacenterNodeID string           `json:"datacenter_node_id"`
			SystemName       string           `json:"system_name"`
			SystemNodeID     string           `json:"system_node_id"`
			UpdatedAt        pgtype.Timestamp `json:"updated_at"`
			Version          int              `json:"version"`
		}
		if err = json.Unmarshal(identifiersJson, &identifiers); err == nil {
			for _, identifier := range identifiers {
				node.Identifiers[identifier.SystemName] = &SystemNodeIdentifier{
					DatacenterNodeID: identifier.DatacenterNodeID,
					SystemName:       identifier.SystemName,
					SystemNodeID:     identifier.SystemNodeID,
					UpdatedAt:        identifier.UpdatedAt.Time,
					Version:          identifier.Version,
				}
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to scan row: %w", err)
	}

	return node, nil
}

type SetNodeIdentifiersArgs struct {
	Nodes      []*DatacenterNode
	SyncSource string // Source of the sync operation (syncnoderegistry, dangerous_insert etc.)
}

type SetNodeIdentifiersResult struct{}

func (nrs *NodeRegistryStore) SetNodeIdentifiers(ctx context.Context, args SetNodeIdentifiersArgs) (*SetNodeIdentifiersResult, error) {
	if args.SyncSource == "" {
		args.SyncSource = SyncSourceNodeRegistry
	}

	tx, err := nrs.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := nrs.processNodesInTx(ctx, tx, args.Nodes, args.SyncSource); err != nil {
		return nil, err
	}

	return &SetNodeIdentifiersResult{}, tx.Commit(ctx)
}

// processNodesInTx handles the per-node insert/update logic within an existing transaction.
// Shared by SetNodeIdentifiers (tests and direct store callers) and CommitBufferedNodes (workflow session sync).
// A node's version depends on rows written for earlier nodes in the same call (a hostname or IP
// taken over, the same node listed twice), so versions are decided in input order against one read
// of the matching rows, then written with a fixed number of statements. One round trip per node
// cannot write a large registry within the commit activity's timeout.
func (nrs *NodeRegistryStore) processNodesInTx(ctx context.Context, tx pgx.Tx, nodes []*DatacenterNode, syncSource string) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	for _, node := range nodes {
		node.Sync.Status = SyncStatusCurrent
		node.Sync.SyncedBy = syncSource
	}

	matching, err := nrs.readMatchingRows(ctx, tx, nodes)
	if err != nil {
		return err
	}

	var unchangedNodes, newNodes []*DatacenterNode
	var newIdentifiers []*SystemNodeIdentifier
	for _, node := range nodes {
		if validateErr := validateTags(node.Tags); validateErr != nil {
			return fmt.Errorf("invalid tags for node %s: %w", node.DatacenterNodeID, validateErr)
		}
		node.Categories = validateCategories(node.Categories)

		// The highest version among rows matching the node's ID, cluster hostname or cluster IP
		// decides, and a row matching the ID wins a tie.
		latest, found := matching.latestNodes[node.DatacenterNodeID]
		topVersion := -1
		if found {
			topVersion = latest.node.Version
		}
		hostnameKey := clusterHostname{clusterID: node.ClusterID, hostname: node.Hostname}
		if version, ok := matching.hostnameVersions[hostnameKey]; ok {
			topVersion = max(topVersion, version)
		}
		ipKey := clusterIP{clusterID: node.ClusterID, ip: node.IP}
		if version, ok := matching.ipVersions[ipKey]; ok {
			topVersion = max(topVersion, version)
		}

		if found && latest.node.Version == topVersion && node.Equal(latest.node) {
			if !latest.newInCall {
				unchangedNodes = append(unchangedNodes, latest.node)
			}
		} else {
			row := &DatacenterNode{
				DatacenterNodeID: node.DatacenterNodeID,
				ClusterID:        node.ClusterID,
				Hostname:         node.Hostname,
				IP:               node.IP,
				Version:          topVersion + 1,
				Tags:             node.Tags,
				Categories:       node.Categories,
			}
			newNodes = append(newNodes, row)
			matching.latestNodes[node.DatacenterNodeID] = latestNodeRow{node: row, newInCall: true}
			matching.hostnameVersions[hostnameKey] = row.Version
			if node.IP.IsValid() {
				matching.ipVersions[ipKey] = row.Version
			}
		}

		for systemName, identifier := range node.Identifiers {
			if identifier.SystemNodeID == "" {
				nrs.metrics.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
					CounterName:    MetricNodeRegistryEmptySystemNodeIDTotal,
					IncrementValue: 1,
				})
				continue
			}

			key := nodeSystem{datacenterNodeID: node.DatacenterNodeID, systemName: systemName}
			latestIdentifier, ok := matching.latestIdentifiers[key]
			if ok && latestIdentifier.SystemNodeID == identifier.SystemNodeID {
				continue
			}
			row := &SystemNodeIdentifier{
				DatacenterNodeID: node.DatacenterNodeID,
				SystemName:       systemName,
				SystemNodeID:     identifier.SystemNodeID,
			}
			if ok {
				row.Version = latestIdentifier.Version + 1
			}
			newIdentifiers = append(newIdentifiers, row)
			matching.latestIdentifiers[key] = row
		}
	}

	if len(unchangedNodes) > 0 {
		nodeIDs := make([]string, len(unchangedNodes))
		versions := make([]int, len(unchangedNodes))
		for i, node := range unchangedNodes {
			nodeIDs[i] = node.DatacenterNodeID
			versions[i] = node.Version
		}
		_, err = tx.Exec(ctx, `
			UPDATE datacenter_nodes
			SET sync_status = @sync_status, last_synced_at = now(), synced_by = @synced_by
			FROM unnest(@datacenter_node_ids::text[], @versions::int[]) AS unchanged(datacenter_node_id, version)
			WHERE datacenter_nodes.tenant_uuid = @tenant_uuid
			AND datacenter_nodes.datacenter_node_id = unchanged.datacenter_node_id
			AND datacenter_nodes.version = unchanged.version`,
			pgx.NamedArgs{
				"tenant_uuid":         tenantUUID,
				"datacenter_node_ids": nodeIDs,
				"versions":            versions,
				"sync_status":         SyncStatusCurrent.String(),
				"synced_by":           syncSource,
			})
		if err != nil {
			return fmt.Errorf("failed to update sync status for unchanged nodes: %w", err)
		}
	}

	if len(newNodes) > 0 {
		_, err = tx.Exec(ctx, `
			CREATE TEMP TABLE datacenter_nodes_sync (
				datacenter_node_id text,
				hostname text,
				cluster_id text,
				ip inet,
				version integer,
				tags text[],
				categories text[]
			) ON COMMIT DROP`)
		if err != nil {
			return fmt.Errorf("failed to create node staging table: %w", err)
		}

		_, err = tx.CopyFrom(ctx,
			pgx.Identifier{"datacenter_nodes_sync"},
			[]string{"datacenter_node_id", "hostname", "cluster_id", "ip", "version", "tags", "categories"},
			pgx.CopyFromSlice(len(newNodes), func(i int) ([]any, error) {
				node := newNodes[i]
				tags := node.Tags
				if tags == nil {
					tags = []string{}
				}
				return []any{node.DatacenterNodeID, node.Hostname, node.ClusterID, node.IP, node.Version, tags, node.Categories}, nil
			}),
		)
		if err != nil {
			return fmt.Errorf("failed to copy nodes into staging table: %w", err)
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO datacenter_nodes (tenant_uuid, datacenter_node_id, hostname, cluster_id, ip, updated_at, version, tags, sync_status, last_synced_at, synced_by, categories)
			SELECT @tenant_uuid, staged.datacenter_node_id, staged.hostname, staged.cluster_id, staged.ip, now(), staged.version, staged.tags, @sync_status, now(), @synced_by, staged.categories
			FROM datacenter_nodes_sync AS staged`,
			pgx.NamedArgs{
				"tenant_uuid": tenantUUID,
				"sync_status": SyncStatusCurrent.String(),
				"synced_by":   syncSource,
			})
		if err != nil {
			return fmt.Errorf("failed to insert nodes: %w", err)
		}
	}

	if len(newIdentifiers) > 0 {
		nodeIDs := make([]string, len(newIdentifiers))
		systemNames := make([]string, len(newIdentifiers))
		systemNodeIDs := make([]string, len(newIdentifiers))
		versions := make([]int, len(newIdentifiers))
		for i, identifier := range newIdentifiers {
			nodeIDs[i] = identifier.DatacenterNodeID
			systemNames[i] = identifier.SystemName
			systemNodeIDs[i] = identifier.SystemNodeID
			versions[i] = identifier.Version
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO datacenter_node_identifiers (tenant_uuid, datacenter_node_id, system_name, system_node_id, updated_at, version)
			SELECT @tenant_uuid, added.datacenter_node_id, added.system_name, added.system_node_id, now(), added.version
			FROM unnest(@datacenter_node_ids::text[], @system_names::text[], @system_node_ids::text[], @versions::int[])
				AS added(datacenter_node_id, system_name, system_node_id, version)`,
			pgx.NamedArgs{
				"tenant_uuid":         tenantUUID,
				"datacenter_node_ids": nodeIDs,
				"system_names":        systemNames,
				"system_node_ids":     systemNodeIDs,
				"versions":            versions,
			})
		if err != nil {
			return fmt.Errorf("failed to insert system identifiers: %w", err)
		}
	}

	nodeIDs := make([]string, len(nodes))
	for i, node := range nodes {
		nodeIDs[i] = node.DatacenterNodeID
	}
	_, err = tx.Exec(ctx, `
		UPDATE datacenter_nodes
		SET sync_status = @sync_status_stale
		WHERE tenant_uuid = @tenant_uuid
		AND datacenter_node_id = ANY(@datacenter_node_ids)
		AND sync_status IS DISTINCT FROM @sync_status_stale
		AND version < (
			SELECT MAX(latest.version) FROM datacenter_nodes AS latest
			WHERE latest.tenant_uuid = datacenter_nodes.tenant_uuid
			AND latest.datacenter_node_id = datacenter_nodes.datacenter_node_id)`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"datacenter_node_ids": nodeIDs,
			"sync_status_stale":   SyncStatusStale.String(),
		})
	if err != nil {
		return fmt.Errorf("failed to mark old versions as stale: %w", err)
	}

	return nil
}

type clusterHostname struct {
	clusterID string
	hostname  string
}

type clusterIP struct {
	clusterID string
	ip        netip.Addr
}

type nodeSystem struct {
	datacenterNodeID string
	systemName       string
}

type latestNodeRow struct {
	node      *DatacenterNode
	newInCall bool
}

// matchingRows holds what processNodesInTx needs to decide versions: each node's latest row, the
// highest version of any row holding each cluster hostname and cluster IP, and each node's latest
// identifier per system.
type matchingRows struct {
	latestNodes       map[string]latestNodeRow
	hostnameVersions  map[clusterHostname]int
	ipVersions        map[clusterIP]int
	latestIdentifiers map[nodeSystem]*SystemNodeIdentifier
}

func (nrs *NodeRegistryStore) readMatchingRows(ctx context.Context, tx pgx.Tx, nodes []*DatacenterNode) (*matchingRows, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	nodeIDs := make([]string, len(nodes))
	clusterIDs := make([]string, len(nodes))
	hostnames := make([]string, len(nodes))
	var ipClusterIDs []string
	var ips []netip.Addr
	for i, node := range nodes {
		nodeIDs[i] = node.DatacenterNodeID
		clusterIDs[i] = node.ClusterID
		hostnames[i] = node.Hostname
		if node.IP.IsValid() {
			ipClusterIDs = append(ipClusterIDs, node.ClusterID)
			ips = append(ips, node.IP)
		}
	}

	matching := &matchingRows{
		latestNodes:       make(map[string]latestNodeRow),
		hostnameVersions:  make(map[clusterHostname]int),
		ipVersions:        make(map[clusterIP]int),
		latestIdentifiers: make(map[nodeSystem]*SystemNodeIdentifier),
	}

	rows, err := tx.Query(ctx, `
		SELECT DISTINCT ON (datacenter_node_id) datacenter_node_id, cluster_id, hostname, ip, tags, categories, version
		FROM datacenter_nodes
		WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = ANY(@datacenter_node_ids)
		ORDER BY datacenter_node_id, version DESC`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "datacenter_node_ids": nodeIDs})
	if err != nil {
		return nil, fmt.Errorf("failed to read latest node versions: %w", err)
	}
	latestNodes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*DatacenterNode, error) {
		var node DatacenterNode
		return &node, row.Scan(&node.DatacenterNodeID, &node.ClusterID, &node.Hostname, &node.IP, &node.Tags, &node.Categories, &node.Version)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read latest node versions: %w", err)
	}
	for _, node := range latestNodes {
		matching.latestNodes[node.DatacenterNodeID] = latestNodeRow{node: node}
	}

	rows, err = tx.Query(ctx, `
		SELECT wanted.cluster_id, wanted.hostname, MAX(datacenter_nodes.version)
		FROM unnest(@cluster_ids::text[], @hostnames::text[]) AS wanted(cluster_id, hostname)
		JOIN datacenter_nodes ON datacenter_nodes.tenant_uuid = @tenant_uuid
			AND datacenter_nodes.cluster_id = wanted.cluster_id
			AND datacenter_nodes.hostname = wanted.hostname
		GROUP BY wanted.cluster_id, wanted.hostname`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "cluster_ids": clusterIDs, "hostnames": hostnames})
	if err != nil {
		return nil, fmt.Errorf("failed to read hostname versions: %w", err)
	}
	var hostnameKey clusterHostname
	var version int
	_, err = pgx.ForEachRow(rows, []any{&hostnameKey.clusterID, &hostnameKey.hostname, &version}, func() error {
		matching.hostnameVersions[hostnameKey] = version
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read hostname versions: %w", err)
	}

	rows, err = tx.Query(ctx, `
		SELECT wanted.cluster_id, wanted.ip, MAX(datacenter_nodes.version)
		FROM unnest(@cluster_ids::text[], @ips::inet[]) AS wanted(cluster_id, ip)
		JOIN datacenter_nodes ON datacenter_nodes.tenant_uuid = @tenant_uuid
			AND datacenter_nodes.cluster_id = wanted.cluster_id
			AND datacenter_nodes.ip = wanted.ip
		GROUP BY wanted.cluster_id, wanted.ip`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "cluster_ids": ipClusterIDs, "ips": ips})
	if err != nil {
		return nil, fmt.Errorf("failed to read IP versions: %w", err)
	}
	var ipKey clusterIP
	_, err = pgx.ForEachRow(rows, []any{&ipKey.clusterID, &ipKey.ip, &version}, func() error {
		matching.ipVersions[ipKey] = version
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read IP versions: %w", err)
	}

	rows, err = tx.Query(ctx, `
		SELECT DISTINCT ON (datacenter_node_id, system_name) datacenter_node_id, system_name, system_node_id, version
		FROM datacenter_node_identifiers
		WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = ANY(@datacenter_node_ids)
		ORDER BY datacenter_node_id, system_name, version DESC`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "datacenter_node_ids": nodeIDs})
	if err != nil {
		return nil, fmt.Errorf("failed to read latest system identifiers: %w", err)
	}
	var identifier SystemNodeIdentifier
	_, err = pgx.ForEachRow(rows, []any{&identifier.DatacenterNodeID, &identifier.SystemName, &identifier.SystemNodeID, &identifier.Version}, func() error {
		row := identifier
		matching.latestIdentifiers[nodeSystem{datacenterNodeID: row.DatacenterNodeID, systemName: row.SystemName}] = &row
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read latest system identifiers: %w", err)
	}

	return matching, nil
}

// --- Session-based buffering for atomic sync ---

type (
	BufferNodesArgs struct {
		SyncRunID  string
		BatchIndex int
		Nodes      []*DatacenterNode
	}
	BufferNodesResult struct{}
)

// BufferNodes stores one batch under SyncRunID and BatchIndex in worker-local memory.
// Used within a Temporal session so all batches accumulate on the same worker.
// BatchIndex makes retries idempotent: the same index is replaced, not appended twice.
func (nrs *NodeRegistryStore) BufferNodes(ctx context.Context, args BufferNodesArgs) (*BufferNodesResult, error) {
	if args.BatchIndex < 0 {
		return nil, fmt.Errorf("invalid batch index %d", args.BatchIndex)
	}
	key := syncRunBufferKey{
		tenantUUID: tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String(),
		syncRunID:  args.SyncRunID,
	}
	bufAny, _ := nrs.syncRunBuffers.buffers.LoadOrStore(key, &syncRunBuffer{
		batches: make(map[int][]*DatacenterNode),
	})
	buf := bufAny.(*syncRunBuffer)
	buf.mu.Lock()
	defer buf.mu.Unlock()
	// Copy so later mutations to args.Nodes do not affect the committed snapshot.
	buf.batches[args.BatchIndex] = append([]*DatacenterNode(nil), args.Nodes...)
	return &BufferNodesResult{}, nil
}

type (
	CommitBufferedNodesArgs struct {
		SyncRunID  string
		SyncSource string
	}
	CommitBufferedNodesResult struct{}
)

// CommitBufferedNodes merges all buffered batches for SyncRunID (ordered by BatchIndex) and
// writes them in one transaction: mark stale (when applicable) + per-node upserts + commit.
// If the buffer is missing (e.g. activity retried on a different worker after session failure),
// returns a non-retryable error so the next scheduled sync picks it up cleanly.
// The buffer is removed only after a successful commit so retryable failures can retry.
func (nrs *NodeRegistryStore) CommitBufferedNodes(ctx context.Context, args CommitBufferedNodesArgs) (*CommitBufferedNodesResult, error) {
	key := syncRunBufferKey{
		tenantUUID: tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String(),
		syncRunID:  args.SyncRunID,
	}
	existing, ok := nrs.syncRunBuffers.buffers.Load(key)
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(
			"no buffered nodes found for sync run (likely retried on a different worker after session failure)",
			"BufferNotFound", nil)
	}
	buf := existing.(*syncRunBuffer)
	buf.mu.Lock()
	keys := make([]int, 0, len(buf.batches))
	for k := range buf.batches {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	var nodes []*DatacenterNode
	for _, k := range keys {
		nodes = append(nodes, buf.batches[k]...)
	}
	buf.mu.Unlock()

	if len(nodes) == 0 {
		nrs.syncRunBuffers.buffers.Delete(key)
		return nil, temporal.NewNonRetryableApplicationError(
			"buffered node list is empty for sync run",
			"BufferEmpty", nil)
	}

	tx, err := nrs.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if args.SyncSource == SyncSourceNodeRegistry {
		_, err = tx.Exec(ctx, `
			UPDATE datacenter_nodes
			SET sync_status = @sync_status_stale
			WHERE tenant_uuid = @tenant_uuid
			AND sync_status != @sync_status_stale`,
			pgx.NamedArgs{
				"tenant_uuid":       tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
				"sync_status_stale": SyncStatusStale.String(),
			})
		if err != nil {
			return nil, fmt.Errorf("failed to mark all current nodes as stale: %w", err)
		}
	}

	if err := nrs.processNodesInTx(ctx, tx, nodes, args.SyncSource); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	nrs.syncRunBuffers.buffers.Delete(key)
	return &CommitBufferedNodesResult{}, nil
}

type markAllCurrentNodesStaleArgs struct{}

type markAllCurrentNodesStaleResult struct{}

func (nrs *NodeRegistryStore) markAllCurrentNodesStale(ctx context.Context, args markAllCurrentNodesStaleArgs) (*markAllCurrentNodesStaleResult, error) {
	_, err := nrs.pool.Exec(ctx, `
		UPDATE datacenter_nodes
		SET sync_status = @sync_status_stale
		WHERE tenant_uuid = @tenant_uuid
		AND sync_status != @sync_status_stale`,
		pgx.NamedArgs{
			"tenant_uuid":       tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"sync_status_stale": SyncStatusStale.String(),
		})
	if err != nil {
		return nil, fmt.Errorf("failed to mark all current nodes as stale: %w", err)
	}

	return &markAllCurrentNodesStaleResult{}, nil
}

// validateTags checks for duplicate tags
func validateTags(tags []string) error {
	seen := make(map[string]bool)
	for _, tag := range tags {
		if seen[tag] {
			return fmt.Errorf("duplicate key value violates unique constraint")
		}
		seen[tag] = true
	}
	return nil
}

// validateCategories deduplicates categories, duplicates should never arrive from a
// well-behaved populator, but we deduplicate defensively
func validateCategories(categories []string) []string {
	seen := make(map[string]bool)
	result := make([]string, 0, len(categories))
	for _, c := range categories {
		if !seen[c] {
			seen[c] = true
			result = append(result, c)
		}
	}
	return result
}

type getNodeByIDArgs struct {
	DatacenterNodeID string
}

type getNodeByIDResult struct {
	DatacenterNode *DatacenterNode
}

func (nrs *NodeRegistryStore) getNodeByID(ctx context.Context, args getNodeByIDArgs) (*getNodeByIDResult, error) {
	rows, err := nrs.pool.Query(ctx, `
		WITH latest_node AS (
			-- Get the latest version of the node
			SELECT
				tenant_uuid,
				datacenter_node_id,
				cluster_id,
				hostname,
				ip,
				updated_at AT TIME ZONE 'UTC' as updated_at,
				version,
				tags,
				sync_status,
				last_synced_at AT TIME ZONE 'UTC' as last_synced_at,
				synced_by,
				categories
			FROM datacenter_nodes
			WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = @datacenter_node_id
			ORDER BY version DESC
			LIMIT 1
		),
		latest_identifiers AS (
			-- Get the latest version of each system identifier
			SELECT
				dni.datacenter_node_id,
				dni.system_name,
				dni.system_node_id,
				dni.updated_at AT TIME ZONE 'UTC' as updated_at,
				dni.version
			FROM (
				SELECT
					datacenter_node_id,
					system_name,
					system_node_id,
					updated_at,
					version,
					ROW_NUMBER() OVER (
						PARTITION BY datacenter_node_id, system_name
						ORDER BY version DESC
					) as row_num
				FROM datacenter_node_identifiers
				WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = @datacenter_node_id
			) dni
			WHERE dni.row_num = 1
		),
		aggregated_identifiers AS (
			-- Aggregate system identifiers into a JSONB object
			SELECT
				datacenter_node_id,
				jsonb_object_agg(
					system_name,
					jsonb_build_object(
						'datacenter_node_id', datacenter_node_id,
						'system_name', system_name,
						'system_node_id', system_node_id,
						'updated_at', updated_at,
						'version', version
					)
				) as identifiers
			FROM latest_identifiers
			GROUP BY datacenter_node_id
		)
		SELECT
			n.tenant_uuid,
			n.datacenter_node_id,
			n.cluster_id,
			n.hostname,
			n.ip,
			n.updated_at,
			n.version,
			COALESCE(i.identifiers, '{}'::jsonb) as identifiers,
			n.tags,
			n.sync_status,
			n.last_synced_at,
			n.synced_by,
			n.categories
		FROM latest_node n
		LEFT JOIN aggregated_identifiers i ON n.datacenter_node_id = i.datacenter_node_id`,
		pgx.NamedArgs{
			"tenant_uuid":        tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"datacenter_node_id": args.DatacenterNodeID,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query node and identifiers: %w", err)
	}
	defer rows.Close()

	node, err := pgx.CollectOneRow(rows, nrs.rowToDatacenterNode)
	if err != nil {
		return nil, err
	}

	return &getNodeByIDResult{DatacenterNode: node}, nil
}

type listNodesWithPaginationArgs struct {
	Page     int
	PageSize int

	// Partial/fuzzy filters (ILIKE matching)
	PartialDatacenterNodeIDFilter string // Supports SLURM node list syntax eg. cpu[00-05]
	PartialClusterIDFilter        string
	PartialHostnameFilter         string // Supports SLURM node list syntax
	PartialIPFilter               string
	PartialSystemNodeIDFilter     string
	PartialTagsFilter             string

	// Exact filters (from GetNodes functionality)
	ExactDatacenterNodeIDsFilter []string
	ExactHostnamesFilter         []string
	// SystemIdentifierFilter restricts results to nodes carrying one of the
	// given system node IDs under the named system. A zero value applies no
	// identifier filtering.
	SystemIdentifierFilter SystemIdentifierFilter
	// ExactTags is a slice of tags to filter by. If empty, no tag filtering is applied.
	// Nodes must have ALL specified tags to match (AND logic).
	ExactTags []string
	// ExactClusterIDs is a slice of cluster IDs to filter by (exact match). If empty, no cluster filtering is applied.
	// Note: This is different from PartialClusterIDFilter which does fuzzy matching.
	ExactClusterIDs []string
	// ExactCategories is a slice of categories to filter by. If empty, no category filtering is applied.
	// Nodes must have AT LEAST ONE of the specified categories to match (OR logic).
	ExactCategories []string

	// SyncStatus filters nodes by their sync status. If empty, no sync status filtering is applied.
	SyncStatus SyncStatus
	// Randomize determines whether to return nodes in random order instead of ordered by datacenter_node_id
	Randomize bool
	// SortByHostname orders nodes by hostname instead of datacenter_node_id. Randomize takes precedence.
	SortByHostname bool
}

type listNodesWithPaginationResult struct {
	Nodes []*DatacenterNode
	Total int
}

// nodeListFilterClause builds the WHERE clause every node listing shares, over
// datacenter_nodes aliased n, keeping only each node's latest version
func nodeListFilterClause(ctx context.Context, args listNodesWithPaginationArgs) (string, pgx.NamedArgs, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	whereConditions := []string{"n.tenant_uuid = @tenant_uuid"}
	namedArgs := pgx.NamedArgs{"tenant_uuid": tenantUUID}

	// Add partial filters if provided
	if args.PartialClusterIDFilter != "" {
		whereConditions = append(whereConditions, "n.cluster_id ~* @partial_cluster_id")
		namedArgs["partial_cluster_id"] = args.PartialClusterIDFilter
	}

	if args.PartialDatacenterNodeIDFilter != "" {
		nodeIDFilter, err := slurmutil.NewNodeListFilter(args.PartialDatacenterNodeIDFilter)
		if err != nil {
			return "", nil, fmt.Errorf("invalid datacenter node ID filter: %w", err)
		}
		cond, sqlArgs := nodeIDFilter.SQLCondition("n.datacenter_node_id", "dcnid_filter")
		whereConditions = append(whereConditions, cond)
		maps.Copy(namedArgs, sqlArgs)
	}

	if args.PartialHostnameFilter != "" {
		hostnameFilter, err := slurmutil.NewNodeListFilter(args.PartialHostnameFilter)
		if err != nil {
			return "", nil, fmt.Errorf("invalid hostname filter: %w", err)
		}
		cond, sqlArgs := hostnameFilter.SQLCondition("n.hostname", "hostname_filter")
		whereConditions = append(whereConditions, cond)
		maps.Copy(namedArgs, sqlArgs)
	}

	if args.PartialIPFilter != "" {
		whereConditions = append(whereConditions, "n.ip::text ~* @partial_ip")
		namedArgs["partial_ip"] = args.PartialIPFilter
	}

	if args.PartialSystemNodeIDFilter != "" {
		whereConditions = append(whereConditions, `EXISTS (
			SELECT 1
			FROM datacenter_node_identifiers
			WHERE tenant_uuid = @tenant_uuid
			AND datacenter_node_id = n.datacenter_node_id
			AND system_node_id ~* @partial_system_node_id
		)`)
		namedArgs["partial_system_node_id"] = args.PartialSystemNodeIDFilter
	}

	if !args.SystemIdentifierFilter.Empty() {
		// Identifier rows are versioned and never deleted, so only the latest
		// version may match; an identifier the node once carried must not.
		whereConditions = append(whereConditions, `EXISTS (
			SELECT 1
			FROM datacenter_node_identifiers i
			WHERE i.tenant_uuid = @tenant_uuid
			AND i.datacenter_node_id = n.datacenter_node_id
			AND i.system_name = @identifier_system_name
			AND i.system_node_id = ANY(@exact_system_node_ids)
			AND NOT EXISTS (
				SELECT 1
				FROM datacenter_node_identifiers newer
				WHERE newer.tenant_uuid = i.tenant_uuid
				AND newer.datacenter_node_id = i.datacenter_node_id
				AND newer.system_name = i.system_name
				AND newer.version > i.version
			)
		)`)
		namedArgs["identifier_system_name"] = args.SystemIdentifierFilter.SystemName
		namedArgs["exact_system_node_ids"] = args.SystemIdentifierFilter.ExactSystemNodeIDs
	}

	// Add exact filters if provided
	if len(args.ExactDatacenterNodeIDsFilter) > 0 {
		whereConditions = append(whereConditions, "n.datacenter_node_id = ANY(@exact_datacenter_node_ids)")
		namedArgs["exact_datacenter_node_ids"] = args.ExactDatacenterNodeIDsFilter
	}

	if len(args.ExactHostnamesFilter) > 0 {
		whereConditions = append(whereConditions, "n.hostname = ANY(@exact_hostnames)")
		namedArgs["exact_hostnames"] = args.ExactHostnamesFilter
	}

	if args.PartialTagsFilter != "" {
		whereConditions = append(whereConditions, "EXISTS (SELECT 1 FROM unnest(n.tags) AS tag WHERE tag ~* @partial_tags)")
		namedArgs["partial_tags"] = args.PartialTagsFilter
	}

	if len(args.ExactTags) > 0 {
		whereConditions = append(whereConditions, "n.tags @> @exact_tags")
		namedArgs["exact_tags"] = args.ExactTags
	}

	if len(args.ExactCategories) > 0 {
		whereConditions = append(whereConditions, "n.categories && @exact_categories")
		namedArgs["exact_categories"] = args.ExactCategories
	}

	if args.SyncStatus != "" {
		whereConditions = append(whereConditions, "n.sync_status = @sync_status")
		namedArgs["sync_status"] = args.SyncStatus.String()
	}

	if len(args.ExactClusterIDs) > 0 {
		whereConditions = append(whereConditions, "n.cluster_id = ANY(@exact_cluster_ids)")
		namedArgs["exact_cluster_ids"] = args.ExactClusterIDs
	}

	// Picking the latest version as one more filter lets Postgres read only the
	// matching rows; ranking every version first cannot push the filters down
	whereConditions = append(whereConditions, `NOT EXISTS (
		SELECT 1
		FROM datacenter_nodes newer
		WHERE newer.tenant_uuid = n.tenant_uuid
		AND newer.datacenter_node_id = n.datacenter_node_id
		AND newer.version > n.version
	)`)

	whereClause := "WHERE " + strings.Join(whereConditions, " AND ")
	return whereClause, namedArgs, nil
}

func (nrs *NodeRegistryStore) listNodesWithPagination(ctx context.Context, args listNodesWithPaginationArgs) (*listNodesWithPaginationResult, error) {
	if args.Page < 1 {
		return nil, fmt.Errorf("page must be greater or equal to 1, got %d", args.Page)
	}

	if args.PageSize < 1 {
		return nil, fmt.Errorf("page size must be greater or equal to 1, got %d", args.PageSize)
	}

	whereClause, namedArgs, err := nodeListFilterClause(ctx, args)
	if err != nil {
		return nil, err
	}

	// First get total count with filters, restricted to the latest version of each node.
	countQuery := fmt.Sprintf(`
		SELECT COUNT(*)
		FROM datacenter_nodes n
		%s`, whereClause)

	// The count and the page must come from one snapshot. Callers compare
	// Total with the rows returned, and a sync that commits between two
	// separate statements would make that comparison wrong.
	tx, err := nrs.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("failed to start read transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var totalCount int
	err = tx.QueryRow(ctx, countQuery, namedArgs).Scan(&totalCount)
	if err != nil {
		return nil, fmt.Errorf("failed to get total count: %w", err)
	}

	// Calculate offset and add pagination arguments
	offset := (args.Page - 1) * args.PageSize
	namedArgs["page_size"] = args.PageSize
	namedArgs["offset"] = offset

	// Determine ordering clause
	orderClause := "ORDER BY n.sync_status = 'current' DESC, n.datacenter_node_id"
	switch {
	case args.Randomize:
		orderClause = "ORDER BY RANDOM()"
	case args.SortByHostname:
		orderClause = "ORDER BY n.sync_status = 'current' DESC, n.hostname, n.datacenter_node_id"
	}

	query := fmt.Sprintf(`
		SELECT
			n.tenant_uuid,
			n.datacenter_node_id,
			n.cluster_id,
			n.hostname,
			n.ip,
			n.updated_at AT TIME ZONE 'UTC' as updated_at,
			n.version,
			COALESCE((
				-- Aggregate the latest version of each system identifier into a JSONB object
				SELECT jsonb_object_agg(
					i.system_name,
					jsonb_build_object(
						'datacenter_node_id', i.datacenter_node_id,
						'system_name', i.system_name,
						'system_node_id', i.system_node_id,
						'updated_at', i.updated_at AT TIME ZONE 'UTC',
						'version', i.version
					)
				)
				FROM datacenter_node_identifiers i
				WHERE i.tenant_uuid = n.tenant_uuid
				AND i.datacenter_node_id = n.datacenter_node_id
				AND NOT EXISTS (
					SELECT 1
					FROM datacenter_node_identifiers newer
					WHERE newer.tenant_uuid = i.tenant_uuid
					AND newer.datacenter_node_id = i.datacenter_node_id
					AND newer.system_name = i.system_name
					AND newer.version > i.version
				)
			), '{}'::jsonb) as identifiers,
			n.tags,
			n.sync_status,
			n.last_synced_at AT TIME ZONE 'UTC' as last_synced_at,
			n.synced_by,
			n.categories
		FROM (
			-- Pick the page first so identifiers are aggregated only for its rows
			SELECT *
			FROM datacenter_nodes n
			%s
			%s
			LIMIT @page_size OFFSET @offset
		) n
		%s`, whereClause, orderClause, orderClause)

	rows, err := tx.Query(ctx, query, namedArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to query nodes: %w", err)
	}
	defer rows.Close()

	nodes, err := pgx.CollectRows(rows, nrs.rowToDatacenterNode)
	if err != nil {
		return nil, fmt.Errorf("failed to collect nodes: %w", err)
	}

	return &listNodesWithPaginationResult{
		Nodes: nodes,
		Total: totalCount,
	}, nil
}

// HostnameNodeID is a node's hostname beside its datacenter node ID: the two
// columns a hostname-to-identity lookup reads
type HostnameNodeID struct {
	Hostname         string `json:"hostname"`
	DatacenterNodeID string `json:"datacenter_node_id"`
}

type listNodeIDsResult struct {
	Nodes []HostnameNodeID `json:"nodes"`
}

// listNodeIDs is listNodesWithPagination reading only the hostname and
// datacenter node ID, for lookups that would otherwise haul every row's
// identifiers back; it takes the same filters and the same latest-version rule
func (nrs *NodeRegistryStore) listNodeIDs(ctx context.Context, args listNodesWithPaginationArgs) (*listNodeIDsResult, error) {
	if args.Page < 1 {
		return nil, fmt.Errorf("page must be greater or equal to 1, got %d", args.Page)
	}
	if args.PageSize < 1 {
		return nil, fmt.Errorf("page size must be greater or equal to 1, got %d", args.PageSize)
	}
	whereClause, namedArgs, err := nodeListFilterClause(ctx, args)
	if err != nil {
		return nil, err
	}
	namedArgs["page_size"] = args.PageSize
	namedArgs["offset"] = (args.Page - 1) * args.PageSize
	rows, err := nrs.pool.Query(ctx, fmt.Sprintf(`
		SELECT n.hostname, n.datacenter_node_id
		FROM datacenter_nodes n
		%s
		ORDER BY n.datacenter_node_id
		LIMIT @page_size OFFSET @offset`, whereClause), namedArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to query node ids: %w", err)
	}
	defer rows.Close()
	nodes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[HostnameNodeID])
	if err != nil {
		return nil, fmt.Errorf("failed to collect node ids: %w", err)
	}
	return &listNodeIDsResult{Nodes: nodes}, nil
}

type getNodeByHostnameArgs struct {
	ClusterID string
	Hostname  string
}

type getNodeByHostnameResult struct {
	DatacenterNode *DatacenterNode
}

func (nrs *NodeRegistryStore) getNodeByHostname(ctx context.Context, args getNodeByHostnameArgs) (*getNodeByHostnameResult, error) {
	rows, err := nrs.pool.Query(ctx, `
		WITH node AS (
			SELECT
				tenant_uuid,
				datacenter_node_id,
				cluster_id,
				hostname,
				ip,
				updated_at AT TIME ZONE 'UTC' as updated_at,
				version,
				tags,
				sync_status,
				last_synced_at AT TIME ZONE 'UTC' as last_synced_at,
				synced_by,
				categories
			FROM datacenter_nodes
			WHERE tenant_uuid = @tenant_uuid AND (@cluster_id = '' OR cluster_id = @cluster_id) AND hostname = @hostname
			ORDER BY version DESC
			LIMIT 1
		),
		latest_identifiers AS (
			-- Get the latest version of each system identifier
			SELECT
				dni.datacenter_node_id,
				dni.system_name,
				dni.system_node_id,
				dni.updated_at AT TIME ZONE 'UTC' as updated_at,
				dni.version
			FROM (
				SELECT
					datacenter_node_id,
					system_name,
					system_node_id,
					updated_at,
					version,
					ROW_NUMBER() OVER (
						PARTITION BY datacenter_node_id, system_name
						ORDER BY version DESC
					) as row_num
				FROM datacenter_node_identifiers
				WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = (SELECT datacenter_node_id FROM node)
			) dni
			WHERE dni.row_num = 1
		),
		aggregated_identifiers AS (
			-- Aggregate system identifiers into a JSONB object
			SELECT
				datacenter_node_id,
				jsonb_object_agg(
					system_name,
					jsonb_build_object(
						'datacenter_node_id', datacenter_node_id,
						'system_name', system_name,
						'system_node_id', system_node_id,
						'updated_at', updated_at,
						'version', version
					)
				) as identifiers
			FROM latest_identifiers
			GROUP BY datacenter_node_id
		)
		SELECT
			n.tenant_uuid,
			n.datacenter_node_id,
			n.cluster_id,
			n.hostname,
			n.ip,
			n.updated_at,
			n.version,
			COALESCE(i.identifiers, '{}'::jsonb) as identifiers,
			n.tags,
			n.sync_status,
			n.last_synced_at,
			n.synced_by,
			n.categories
		FROM node n
		LEFT JOIN aggregated_identifiers i ON n.datacenter_node_id = i.datacenter_node_id`,
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"cluster_id":  args.ClusterID,
			"hostname":    args.Hostname,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query node: %w", err)
	}
	defer rows.Close()

	node, err := pgx.CollectOneRow(rows, nrs.rowToDatacenterNode)
	if err != nil {
		return nil, err
	}

	return &getNodeByHostnameResult{DatacenterNode: node}, nil
}

// getClusterIDs returns all unique cluster IDs visible to the caller's tenant.
func (nrs *NodeRegistryStore) getClusterIDs(ctx context.Context) ([]string, error) {
	rows, err := nrs.pool.Query(ctx, `
		SELECT DISTINCT cluster_id
		FROM datacenter_nodes
		WHERE tenant_uuid = @tenant_uuid
		ORDER BY cluster_id
	`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query cluster IDs: %w", err)
	}
	defer rows.Close()

	var clusterIDs []string
	for rows.Next() {
		var clusterID string
		if err := rows.Scan(&clusterID); err != nil {
			return nil, fmt.Errorf("failed to scan cluster ID: %w", err)
		}
		clusterIDs = append(clusterIDs, clusterID)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating cluster IDs: %w", err)
	}

	return clusterIDs, nil
}

func (nrs *NodeRegistryStore) getCategoryNames(ctx context.Context) ([]string, error) {
	rows, err := nrs.pool.Query(ctx, `
		SELECT DISTINCT unnest(categories) AS category
		FROM (
			SELECT DISTINCT ON (datacenter_node_id) categories
			FROM datacenter_nodes
			WHERE tenant_uuid = @tenant_uuid
			ORDER BY datacenter_node_id, version DESC
		) latest
		ORDER BY category
	`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query category names: %w", err)
	}
	defer rows.Close()

	var categoryNames []string
	for rows.Next() {
		var categoryName string
		if err := rows.Scan(&categoryName); err != nil {
			return nil, fmt.Errorf("failed to scan category name: %w", err)
		}
		categoryNames = append(categoryNames, categoryName)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating category names: %w", err)
	}

	return categoryNames, nil
}

type getNodeBySystemNodeIDArgs struct {
	ClusterID    string
	SystemName   string
	SystemNodeID string
}

type getNodeBySystemNodeIDResult struct {
	DatacenterNode *DatacenterNode
}

func (nrs *NodeRegistryStore) getNodeBySystemNodeID(ctx context.Context, args getNodeBySystemNodeIDArgs) (*getNodeBySystemNodeIDResult, error) {
	rows, err := nrs.pool.Query(ctx, `
		WITH node AS (
			SELECT
				dn.tenant_uuid,
				dn.datacenter_node_id,
				dn.cluster_id,
				dn.hostname,
				dn.ip,
				dn.updated_at AT TIME ZONE 'UTC' as updated_at,
				dn.version,
				dn.tags,
				dn.sync_status,
				dn.last_synced_at AT TIME ZONE 'UTC' as last_synced_at,
				dn.synced_by,
				dn.categories
			FROM datacenter_nodes dn JOIN datacenter_node_identifiers dni ON dn.tenant_uuid = dni.tenant_uuid AND dn.datacenter_node_id = dni.datacenter_node_id
			WHERE dn.tenant_uuid = @tenant_uuid AND (@cluster_id = '' OR dn.cluster_id = @cluster_id) AND dni.system_name = @system_name AND dni.system_node_id = @system_node_id
			ORDER BY dn.version DESC
			LIMIT 1
		),
		latest_identifiers AS (
			-- Get the latest version of each system identifier
			SELECT
				dni.datacenter_node_id,
				dni.system_name,
				dni.system_node_id,
				dni.updated_at AT TIME ZONE 'UTC' as updated_at,
				dni.version
			FROM (
				SELECT
					datacenter_node_id,
					system_name,
					system_node_id,
					updated_at,
					version,
					ROW_NUMBER() OVER (
						PARTITION BY datacenter_node_id, system_name
						ORDER BY version DESC
					) as row_num
				FROM datacenter_node_identifiers
				WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = (SELECT datacenter_node_id FROM node)
			) dni
			WHERE dni.row_num = 1
		),
		aggregated_identifiers AS (
			-- Aggregate system identifiers into a JSONB object
			SELECT
				datacenter_node_id,
				jsonb_object_agg(
					system_name,
					jsonb_build_object(
						'datacenter_node_id', datacenter_node_id,
						'system_name', system_name,
						'system_node_id', system_node_id,
						'updated_at', updated_at,
						'version', version
					)
				) as identifiers
			FROM latest_identifiers
			GROUP BY datacenter_node_id
		)
		SELECT
			n.tenant_uuid,
			n.datacenter_node_id,
			n.cluster_id,
			n.hostname,
			n.ip,
			n.updated_at,
			n.version,
			COALESCE(i.identifiers, '{}'::jsonb) as identifiers,
			n.tags,
			n.sync_status,
			n.last_synced_at,
			n.synced_by,
			n.categories
		FROM node n
		LEFT JOIN aggregated_identifiers i ON n.datacenter_node_id = i.datacenter_node_id`,
		pgx.NamedArgs{
			"tenant_uuid":    tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"cluster_id":     args.ClusterID,
			"system_name":    args.SystemName,
			"system_node_id": args.SystemNodeID,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query node: %w", err)
	}
	defer rows.Close()

	node, err := pgx.CollectOneRow(rows, nrs.rowToDatacenterNode)
	if err != nil {
		return nil, err
	}

	return &getNodeBySystemNodeIDResult{DatacenterNode: node}, nil
}

type getConflictingNodesByDatacenterNodeIDArgs struct{}

type getConflictingNodesByDatacenterNodeIDResult struct {
	ConflictingNodes []*DatacenterNode
}

// getConflictingNodesByDatacenterNodeID returns nodes that have multiple cluster_ids or hostnames for the same datacenter_node_id
func (nrs *NodeRegistryStore) getConflictingNodesByDatacenterNodeID(ctx context.Context, args getConflictingNodesByDatacenterNodeIDArgs) (*getConflictingNodesByDatacenterNodeIDResult, error) {
	rows, err := nrs.pool.Query(ctx, `
		WITH inconsistent_nodes AS (
			SELECT datacenter_node_id
			FROM datacenter_nodes
			WHERE tenant_uuid = @tenant_uuid
			GROUP BY datacenter_node_id
			HAVING COUNT(DISTINCT cluster_id) > 1 OR COUNT(DISTINCT hostname) > 1
		),
		node_data AS (
			SELECT
				dn.tenant_uuid,
				dn.datacenter_node_id,
				dn.cluster_id,
				dn.hostname,
				dn.ip,
				dn.updated_at AT TIME ZONE 'UTC' as updated_at,
				dn.version,
				dn.tags,
				dn.sync_status,
				dn.last_synced_at AT TIME ZONE 'UTC' as last_synced_at,
				dn.synced_by,
				dn.categories
			FROM datacenter_nodes dn
			INNER JOIN inconsistent_nodes in_nodes ON dn.datacenter_node_id = in_nodes.datacenter_node_id
			WHERE dn.tenant_uuid = @tenant_uuid
		),
		identifiers AS (
			SELECT
				datacenter_node_id,
				version,
				jsonb_object_agg(
					system_name,
					jsonb_build_object(
						'datacenter_node_id', datacenter_node_id,
						'system_name', system_name,
						'system_node_id', system_node_id,
						'updated_at', updated_at AT TIME ZONE 'UTC',
						'version', version
					)
				) as identifiers
			FROM datacenter_node_identifiers
			WHERE tenant_uuid = @tenant_uuid
			GROUP BY datacenter_node_id, version
		)
		SELECT
			n.tenant_uuid,
			n.datacenter_node_id,
			n.cluster_id,
			n.hostname,
			n.ip,
			n.updated_at,
			n.version,
			COALESCE(i.identifiers, '{}'::jsonb) as identifiers,
			n.tags,
			n.sync_status,
			n.last_synced_at,
			n.synced_by,
			n.categories
		FROM node_data n
		LEFT JOIN identifiers i ON n.datacenter_node_id = i.datacenter_node_id AND n.version = i.version
		ORDER BY n.datacenter_node_id, n.version DESC`,
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query duplicate nodes: %w", err)
	}
	defer rows.Close()

	conflictingNodes, err := pgx.CollectRows(rows, nrs.rowToDatacenterNode)
	if err != nil {
		return nil, fmt.Errorf("failed to collect rows: %w", err)
	}

	return &getConflictingNodesByDatacenterNodeIDResult{ConflictingNodes: conflictingNodes}, nil
}

type getConflictingNodesByClusterAndHostnameArgs struct{}

type getConflictingNodesByClusterAndHostnameResult struct {
	ConflictingNodes []*DatacenterNode
}

// getConflictingNodesByClusterAndHostname returns nodes that have multiple datacenter_node_ids for the same pair of cluster_id and hostname
func (nrs *NodeRegistryStore) getConflictingNodesByClusterAndHostname(ctx context.Context, args getConflictingNodesByClusterAndHostnameArgs) (*getConflictingNodesByClusterAndHostnameResult, error) {
	rows, err := nrs.pool.Query(ctx, `
		WITH latest_versions AS (
			SELECT datacenter_node_id, MAX(version) as version
			FROM datacenter_nodes
			WHERE tenant_uuid = @tenant_uuid
			GROUP BY datacenter_node_id
		),
		duplicates AS (
			SELECT cluster_id, hostname
			FROM datacenter_nodes dn
			INNER JOIN latest_versions lv ON dn.datacenter_node_id = lv.datacenter_node_id
				AND dn.version = lv.version
			WHERE dn.tenant_uuid = @tenant_uuid
			GROUP BY cluster_id, hostname
			HAVING COUNT(*) > 1
		),
		node_data AS (
			SELECT
				dn.tenant_uuid,
				dn.datacenter_node_id,
				dn.cluster_id,
				dn.hostname,
				dn.ip,
				dn.updated_at AT TIME ZONE 'UTC' as updated_at,
				dn.version,
				dn.tags,
				dn.sync_status,
				dn.last_synced_at AT TIME ZONE 'UTC' as last_synced_at,
				dn.synced_by,
				dn.categories
			FROM datacenter_nodes dn
			INNER JOIN latest_versions lv ON dn.datacenter_node_id = lv.datacenter_node_id
				AND dn.version = lv.version
			INNER JOIN duplicates d ON dn.cluster_id = d.cluster_id
				AND dn.hostname = d.hostname
			WHERE dn.tenant_uuid = @tenant_uuid
		),
		identifiers AS (
			SELECT
				datacenter_node_id,
				version,
				jsonb_object_agg(
					system_name,
					jsonb_build_object(
						'datacenter_node_id', datacenter_node_id,
						'system_name', system_name,
						'system_node_id', system_node_id,
						'updated_at', updated_at AT TIME ZONE 'UTC',
						'version', version
					)
				) as identifiers
			FROM datacenter_node_identifiers
			WHERE tenant_uuid = @tenant_uuid
			GROUP BY datacenter_node_id, version
		)
		SELECT
			n.tenant_uuid,
			n.datacenter_node_id,
			n.cluster_id,
			n.hostname,
			n.ip,
			n.updated_at,
			n.version,
			COALESCE(i.identifiers, '{}'::jsonb) as identifiers,
			n.tags,
			n.sync_status,
			n.last_synced_at,
			n.synced_by,
			n.categories
		FROM node_data n
		LEFT JOIN identifiers i ON n.datacenter_node_id = i.datacenter_node_id AND n.version = i.version
		ORDER BY n.cluster_id, n.hostname, n.datacenter_node_id`,
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query duplicate nodes by cluster and hostname: %w", err)
	}
	defer rows.Close()

	nodes, err := pgx.CollectRows(rows, nrs.rowToDatacenterNode)
	if err != nil {
		return nil, fmt.Errorf("failed to collect rows: %w", err)
	}

	return &getConflictingNodesByClusterAndHostnameResult{ConflictingNodes: nodes}, nil
}
