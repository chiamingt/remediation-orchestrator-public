// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"html/template"
	"log/slog"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

//go:embed templates/*
var templateFS embed.FS

const (
	defaultPageSize = 50
	maxPageSize     = 200

	optKeyDataSource = "data_source"
)

type noderegistryUI struct {
	store           *NodeRegistryStore
	entrypointStore store.Store
}

func newNoderegistryUI(nrStore *NodeRegistryStore, entrypointStore store.Store) *noderegistryUI {
	return &noderegistryUI{
		store:           nrStore,
		entrypointStore: entrypointStore,
	}
}

func (n *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	newNoderegistryUI(n.store, n.entrypointStore).registerRoutes(mux)
	n.registerAPIRoutes(mux, slog.Default())
}

func (ui *noderegistryUI) registerRoutes(mux *authz.AuthorizedMux) {
	mux.HandleFunc("GET /system/noderegistry", rbac.ScopeNodeView, ui.noderegistryOverviewEndpoint)
	// API endpoint for getting a node by datacenter node ID
	// @Summary Get Node by Datacenter Node ID
	// @Description Returns detailed information about the specified datacenter node
	// @Tags registry
	// @Produce json
	// @Param datacenter_node_id path string true "Datacenter Node ID"
	// @Success 200 {object} DatacenterNode "OK"
	// @Failure 400 {string} string "Bad Request"
	// @Failure 404 {string} string "Not Found"
	// @Failure 500 {string} string "Internal Server Error"
	// @Router /api/v0/noderegistry/get_node_by_id/{datacenter_node_id} [get]
	mux.HandleFunc("GET /api/v0/noderegistry/get_node_by_id/{datacenter_node_id}", rbac.ScopeNodeView, ui.apiGetNodeByDatacenterNodeID)

	// API endpoint for getting the latest node by hostname in a cluster
	// @Summary Get Latest Node by Hostname
	// @Description Returns detailed information about the most recent node with the specified hostname in the specified cluster
	// @Tags registry
	// @Produce json
	// @Param cluster_id path string true "Cluster ID"
	// @Param hostname path string true "Hostname"
	// @Success 200 {object} map[string]interface{} "OK"
	// @Failure 400 {string} string "Bad Request"
	// @Failure 404 {string} string "Not Found"
	// @Failure 500 {string} string "Internal Server Error"
	// @Router /api/v0/noderegistry/get_node_by_hostname/{cluster_id}/{hostname} [get]
	mux.HandleFunc("GET /api/v0/noderegistry/get_node_by_hostname/{cluster_id}/{hostname}", rbac.ScopeNodeView, ui.apiGetNodeByHostname)

	// API endpoint for listing all cluster IDs
	// @Summary List Cluster IDs
	// @Description Returns a list of all unique cluster IDs in the node registry
	// @Tags registry
	// @Produce json
	// @Success 200 {object} map[string]interface{} "OK"
	// @Failure 500 {string} string "Internal Server Error"
	// @Router /api/v0/noderegistry/clusters [get]
	mux.HandleFunc("GET /api/v0/noderegistry/clusters", rbac.ScopeNodeView, ui.apiListClusters)

	// @Summary Sync history
	// @Description Returns populate_node_registry workflow executions in a time range with status and failure info
	// @Tags registry
	// @Produce json
	// @Param from query string false "Start time (RFC3339). Defaults to 48h ago."
	// @Param to query string false "End time (RFC3339). Defaults to now."
	// @Param limit query int false "Max results (default 50, max 200)"
	// @Success 200 {object} syncHistoryResponse "OK"
	// @Failure 400 {string} string "Bad Request"
	// @Failure 500 {string} string "Internal Server Error"
	// @Router /api/v0/noderegistry/sync/history [get]
	mux.HandleFunc("GET /api/v0/noderegistry/sync/history", rbac.ScopeNodeView, ui.apiSyncHistory)
}

func (ui *noderegistryUI) getUserFriendlySyncStatus(sync SyncInfo) string {
	switch sync.Status {
	case SyncStatusCurrent:
		return "Current"
	case SyncStatusStale:
		return "Historical"
	default:
		return "Unknown"
	}
}

func (ui *noderegistryUI) getSyncStatusFromUserFriendlyStatus(status string) SyncStatus {
	input := strings.ToLower(strings.TrimSpace(status))

	if input == "" {
		return ""
	}

	if strings.HasPrefix("current", input) {
		return SyncStatusCurrent
	}
	if strings.HasPrefix("historical", input) {
		return SyncStatusStale
	}
	if strings.HasPrefix("unknown", input) {
		return SyncStatusUnknown
	}

	return ""
}

// sanitizeForHTMLID returns a string safe for use as an HTML id (alphanumeric and hyphen).
func sanitizeForHTMLID(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else if r == ' ' || r == '.' || r == ':' {
			b.WriteRune('-')
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return b.String()
}

// isInvalidIP returns true for loopback, link-local, unspecified, and multicast addresses.
func isInvalidIP(ip netip.Addr) bool {
	return ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsUnspecified() || ip.IsMulticast()
}

// invalidIPReason returns a human-readable reason why the IP is invalid, or empty string if valid.
func invalidIPReason(ip netip.Addr) string {
	switch {
	case ip.IsLoopback():
		return "Loopback address: cannot be used to reach this host from another machine."
	case ip.IsLinkLocalUnicast():
		return "Link-local address: only valid on the local network segment, not routable."
	case ip.IsUnspecified():
		return "Unspecified address (0.0.0.0 / ::): no IP assigned."
	case ip.IsMulticast():
		return "Multicast address: used for group communication, not a valid host IP."
	default:
		return ""
	}
}

// SyncInfoWithID is passed to the table formatter so we can render a unique tooltip content id per row.
type SyncInfoWithID struct {
	Sync           SyncInfo
	ContentID      string
	DataSourceName string
}

// formatSyncInfo formats the sync information as nve-badge with useSharedTooltip (hidden span + badge with data-tooltip-content-id).
func (ui *noderegistryUI) formatSyncInfo(v any) string {
	var sync SyncInfo
	var contentID string
	var dataSourceName string
	if withID, ok := v.(SyncInfoWithID); ok {
		sync = withID.Sync
		contentID = withID.ContentID
		dataSourceName = withID.DataSourceName
	} else {
		sync = v.(SyncInfo)
		contentID = "noderegistry-sync-unknown"
	}

	badgeStatus := ui.getSyncBadgeStatus(sync.Status)
	label := ui.getUserFriendlySyncStatus(sync)
	tooltipHTML := ui.buildSyncTooltipHTML(sync, dataSourceName)

	return fmt.Sprintf(
		`<span id="%s" style="display:none">%s</span><nve-badge status="%s" container="flat" style="cursor:help" interestfor="noderegistry-sync-tooltip" data-tooltip-content-id="%s">%s</nve-badge>`,
		html.EscapeString(contentID),
		tooltipHTML,
		badgeStatus,
		html.EscapeString(contentID),
		html.EscapeString(label),
	)
}

// getSyncBadgeStatus returns the nve-badge status attribute for the sync status (consistent with Elements usage).
func (ui *noderegistryUI) getSyncBadgeStatus(status SyncStatus) string {
	switch status {
	case SyncStatusCurrent:
		return "success"
	case SyncStatusStale:
		return "warning"
	default:
		return "ignored"
	}
}

// buildSyncTooltipHTML returns HTML content for the shared tooltip.
func (ui *noderegistryUI) buildSyncTooltipHTML(sync SyncInfo, dataSourceName string) string {
	statusText := html.EscapeString(ui.getUserFriendlySyncStatus(sync))
	// statusExplanation is from getSyncStatusExplanation (fixed strings with <code> tags); do not escape so HTML renders
	statusExplanation := ui.getSyncStatusExplanation(sync.Status, sync.SyncedBy, dataSourceName)
	syncedBy := ui.formatSyncedBy(sync.SyncedBy, dataSourceName)
	syncTime := ui.formatSyncTime(sync.LastSyncedAt)

	var b strings.Builder
	b.WriteString(`<div style="font-size: 0.8rem;">`)
	if statusText != "" {
		fmt.Fprintf(&b, `<div><strong>Status:</strong> %s</div>`, statusText)
	}
	if statusExplanation != "" {
		fmt.Fprintf(&b, `<div style="margin-top: 8px;"><em>%s</em></div>`, statusExplanation)
	}
	if syncedBy != "" {
		fmt.Fprintf(&b, `<div style="margin-top: 8px;"><strong>Synced by:</strong> %s</div>`, syncedBy)
	}
	fmt.Fprintf(&b, `<div><strong>Time:</strong> %s</div>`, html.EscapeString(syncTime))
	b.WriteString("</div>")
	return b.String()
}

// resolveDisplaySource returns the data source display name for a given syncedBy value.
// For automated syncs (syncnoderegistry), uses the resolved dataSourceName from entrypoint opts.
// For other sources, returns syncedBy as-is.
func resolveDisplaySource(syncedBy string, dataSourceName string) string {
	if syncedBy == SyncSourceNodeRegistry {
		return dataSourceName
	}
	return syncedBy
}

// getSyncStatusExplanation returns a user-friendly explanation for the sync status
func (ui *noderegistryUI) getSyncStatusExplanation(status SyncStatus, syncedBy string, dataSourceName string) string {
	source := html.EscapeString(resolveDisplaySource(syncedBy, dataSourceName))
	if source == "" {
		source = "the datacenter API"
	}
	switch status {
	case SyncStatusCurrent:
		return fmt.Sprintf("Node is actively reported by <strong>%s</strong>.", source)
	case SyncStatusStale:
		return fmt.Sprintf("Node is no longer reported by <strong>%s</strong>, but it was at one point. (e.g., node was terminated and sent back)", source)
	default: // SyncStatusUnknown
		return "Legacy data from before sync tracking. Will be synced automatically on next <code>schedule_populate_node_registry</code> workflow run."
	}
}

// formatSyncedBy formats the synced-by field for the tooltip display.
func (ui *noderegistryUI) formatSyncedBy(syncedBy string, dataSourceName string) string {
	display := resolveDisplaySource(syncedBy, dataSourceName)
	if display == "" {
		return "System"
	}
	return html.EscapeString(display)
}

// formatSyncTime formats the last synced time as human-readable text for the tooltip
func (ui *noderegistryUI) formatSyncTime(lastSyncedAt *time.Time) string {
	if lastSyncedAt == nil {
		return "Never"
	}
	timeAgo := time.Since(*lastSyncedAt)
	var relative string
	switch {
	case timeAgo < time.Hour:
		relative = fmt.Sprintf("%d min ago", int(timeAgo.Minutes()))
	case timeAgo < 24*time.Hour:
		relative = fmt.Sprintf("%d hrs ago", int(timeAgo.Hours()))
	default:
		days := int(timeAgo.Hours() / 24)
		relative = fmt.Sprintf("%d days ago", days)
	}
	return fmt.Sprintf("%s (%s)", lastSyncedAt.Format("2006-01-02 15:04:05 UTC"), relative)
}

// noderegistryNodeTableProvider implements htmlutil.DataProvider
type noderegistryNodeTableProvider struct {
	store *NodeRegistryStore
	ui    *noderegistryUI
}

// GetData fetches and filters node data based on the provided request
func (p *noderegistryNodeTableProvider) GetData(ctx context.Context, req htmlutil.TableRequest) (htmlutil.TableData, error) {
	// Resolve the data source display name once per request from entrypoint opts.
	var dataSourceName string
	if p.ui.entrypointStore != nil {
		eps, err := p.ui.entrypointStore.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeScriptNodeRegistryPopulator)
		if err == nil && len(eps) == 1 {
			ds, optErr := scriptrt.GetOptionalEntrypointOpt[string](eps[0], optKeyDataSource)
			if optErr == nil {
				dataSourceName = *ds
			}
		}
	}

	if err := req.ValidateRegexFilters("cluster_id", "datacenter_node_id", "hostname", "ip", "system_node_ids", "tags"); err != nil {
		return htmlutil.TableData{}, err
	}

	// Apply filters to the query
	args := listNodesWithPaginationArgs{
		Page:     req.Page,
		PageSize: req.PageSize,
	}

	// Apply filters from the request to our args
	if clusterFilter, ok := req.Filters["cluster_id"]; ok && clusterFilter != "" {
		args.PartialClusterIDFilter = clusterFilter
	}
	if nodeFilter, ok := req.Filters["datacenter_node_id"]; ok && nodeFilter != "" {
		args.PartialDatacenterNodeIDFilter = nodeFilter
	}
	if hostnameFilter, ok := req.Filters["hostname"]; ok && hostnameFilter != "" {
		args.PartialHostnameFilter = hostnameFilter
	}
	if ipFilter, ok := req.Filters["ip"]; ok && ipFilter != "" {
		args.PartialIPFilter = ipFilter
	}
	if systemNodeIDFilter, ok := req.Filters["system_node_ids"]; ok && systemNodeIDFilter != "" {
		args.PartialSystemNodeIDFilter = systemNodeIDFilter
	}

	// The filter is `sync_info` intentionally because that's the name of the column passed to the table.
	if syncStatusFilter, ok := req.Filters["sync_info"]; ok && syncStatusFilter != "" {
		args.SyncStatus = p.ui.getSyncStatusFromUserFriendlyStatus(syncStatusFilter)
	}

	if tagsFilter, ok := req.Filters["tags"]; ok && tagsFilter != "" {
		args.PartialTagsFilter = tagsFilter
	}

	if categoryFilter, ok := req.Filters["categories"]; ok && categoryFilter != "" {
		args.ExactCategories = []string{categoryFilter}
	}

	// Get nodes with pagination from the activities
	result, err := p.store.listNodesWithPagination(ctx, args)
	if err != nil {
		return htmlutil.TableData{}, fmt.Errorf("failed to get nodes: %w", err)
	}

	// Format the data for the table
	rows := make([]any, len(result.Nodes))
	for i, node := range result.Nodes {
		ipStr := ""
		if node.IP.IsValid() {
			ipStr = node.IP.String()
		}
		rowData := map[string]any{
			"cluster_id":         node.ClusterID,
			"datacenter_node_id": node.DatacenterNodeID,
			"hostname":           node.Hostname,
			"ip":                 ipStr,
			"system_node_ids":    node.Identifiers,
			"version":            strconv.Itoa(node.Version),
			"sync_info":          SyncInfoWithID{Sync: node.Sync, ContentID: "noderegistry-sync-" + sanitizeForHTMLID(node.DatacenterNodeID), DataSourceName: dataSourceName},
			"tags":               node.Tags,
			"categories":         node.Categories,
		}
		rows[i] = rowData
	}

	return htmlutil.TableData{
		TotalItems: result.Total,
		Rows:       rows,
	}, nil
}

// createNoderegistryNodeTable creates and configures the noderegistry node table
func (ui *noderegistryUI) createNoderegistryNodeTable() (*htmlutil.Table, error) {
	// Create our data provider
	noderegistryNodeProvider := &noderegistryNodeTableProvider{
		store: ui.store,
		ui:    ui,
	}

	// Create our table
	table, err := htmlutil.NewTable(
		htmlutil.TableOptions{
			ID:               "noderegistry-nodes",
			BasePath:         "/system/noderegistry",
			PageSizes:        []int{25, 50, 100, 250},
			ResizableColumns: true,
			FitWidth:         true,
			FieldFormatters: map[string]htmlutil.FieldFormatter{
				"ip": func(value any) template.HTML {
					ipStr := value.(string)
					if ipStr == "" {
						return ""
					}
					if addr, err := netip.ParseAddr(ipStr); err == nil && isInvalidIP(addr) {
						reason := invalidIPReason(addr)
						contentID := "noderegistry-ip-" + sanitizeForHTMLID(ipStr)
						return template.HTML(fmt.Sprintf(
							`<span id="%s" style="display:none">%s</span><span style="color: var(--nve-color-status-error, red); font-weight: 600; cursor: help;" interestfor="noderegistry-ip-tooltip" data-tooltip-content-id="%s">%s</span>`,
							html.EscapeString(contentID),
							html.EscapeString(reason),
							html.EscapeString(contentID),
							html.EscapeString(ipStr),
						))
					}
					return template.HTML(html.EscapeString(ipStr))
				},
				"sync_info": func(value any) template.HTML {
					return template.HTML(ui.formatSyncInfo(value))
				},
				"system_node_ids": func(value any) template.HTML {
					identifiers := value.(map[string]*SystemNodeIdentifier)
					var badges []string
					for system, identifier := range wfutil.Iterate[string, *SystemNodeIdentifier](identifiers) {
						badge := fmt.Sprintf(`<maestro-system-node-id-tag system="%s" node-id="%s"></maestro-system-node-id-tag> `, html.EscapeString(system), html.EscapeString(identifier.SystemNodeID))
						badges = append(badges, badge)
					}
					return template.HTML(strings.Join(badges, ""))
				},
				"tags": func(value any) template.HTML {
					tags := value.([]string)
					var badges []string
					for _, tag := range tags {
						badge := fmt.Sprintf(`<nve-badge color="purple-plum">%s</nve-badge> `, html.EscapeString(tag))
						badges = append(badges, badge)
					}
					return template.HTML(strings.Join(badges, ""))
				},
				"categories": func(value any) template.HTML {
					categories := value.([]string)
					var badges []string
					for _, category := range categories {
						badge := fmt.Sprintf(`<nve-badge color="blue-cobalt">%s</nve-badge> `, html.EscapeString(category))
						badges = append(badges, badge)
					}
					return template.HTML(strings.Join(badges, ""))
				},
			},
			Columns: []htmlutil.Column{
				{
					ID:                "datacenter_node_id",
					Header:            "Datacenter Node ID",
					Field:             "datacenter_node_id",
					Width:             "180px",
					Sortable:          false,
					Filterable:        true,
					FilterDescription: slurmutil.NodeListFilterDescription,
				},
				{
					ID:                "cluster_id",
					Header:            "Cluster ID",
					Field:             "cluster_id",
					Width:             "160px",
					Sortable:          false,
					Filterable:        true,
					FilterDescription: htmlutil.RegexFilterDescription,
				},
				{
					ID:                "hostname",
					Header:            "Hostname",
					Field:             "hostname",
					Width:             "minmax(320px, 1fr)",
					Sortable:          false,
					Filterable:        true,
					FilterDescription: slurmutil.NodeListFilterDescription,
					Href: func(row any) string {
						rowData := row.(map[string]any)
						hostname := rowData["hostname"].(string)
						return fmt.Sprintf("/monitor/node?nodeId=%s", html.EscapeString(hostname))
					},
				},
				{
					ID:                "ip",
					Header:            "IP",
					Field:             "ip",
					Width:             "140px",
					Sortable:          false,
					Filterable:        true,
					FilterDescription: htmlutil.RegexFilterDescription,
				},
				{
					ID:         "sync_info",
					Header:     "Sync Status",
					Field:      "sync_info",
					Sortable:   false,
					Filterable: true,
					Width:      "140px",
				},
				{
					ID:                "system_node_ids",
					Header:            "System Node IDs",
					Field:             "system_node_ids",
					Width:             "180px",
					WrapContent:       true,
					Sortable:          false,
					Filterable:        true,
					FilterDescription: htmlutil.RegexFilterDescription,
				},
				{
					ID:                "tags",
					Header:            "Tags",
					Field:             "tags",
					Width:             "240px",
					WrapContent:       true,
					Sortable:          false,
					Filterable:        true,
					FilterDescription: htmlutil.RegexFilterDescription,
				},
				{
					ID:                "categories",
					Header:            "Categories",
					Field:             "categories",
					HiddenByDefault:   true,
					Filterable:        true,
					FilterDescription: "Exact category name.",
					WrapContent:       true,
				},
				{
					ID:     "version",
					Header: "Version",
					Field:  "version",
					Width:  "90px",
				},
			},
			DefaultSort: &htmlutil.SortOption{
				Column:    "datacenter_node_id",
				Direction: htmlutil.SortAsc,
			},
			ExportFormats: []htmlutil.ExportFormat{
				{
					Format: "CSV",
					Options: []htmlutil.ExportOption{
						{Label: "Filtered", URL: "#"},
						{Label: "Full", URL: "/system/noderegistry?format=csv"},
					},
				},
			},
		},
		noderegistryNodeProvider,
	)

	return table, err
}

func (ui *noderegistryUI) noderegistryOverviewEndpoint(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Create noderegistry node table
	nodesTable, err := ui.createNoderegistryNodeTable()
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to create node registry table", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create node table")
		return
	}

	result, err := ui.store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{
		Page:     1,
		PageSize: maxPageSize,
	})
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to get node registry nodes", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to get nodes")
		return
	}

	// Render the table within the overview page
	pageRenderer := func(tableHTML template.HTML, r *http.Request) ([]byte, error) {
		return htmlutil.RenderTemplateBytes(r.Context(), templateFS, "templates/noderegistry_overview.html", htmlutil.MapPage{
			"Table":       tableHTML,
			"Title":       "Node Registry Overview",
			"LastUpdated": time.Now(),
			"TotalNodes":  result.Total,
		})
	}

	// Use the table's handler
	handler := nodesTable.CreateHandler(pageRenderer)
	handler(w, r)
}

// sendJSONError writes a JSON error response with the specified message, status code, and additional fields
func (ui *noderegistryUI) sendJSONError(w http.ResponseWriter, message string, statusCode int, additionalFields map[string]interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	errorResponse := map[string]interface{}{
		"error":     message,
		"timestamp": time.Now().UTC(),
	}

	// Add any additional fields to the response
	for key, value := range additionalFields {
		errorResponse[key] = value
	}

	json.NewEncoder(w).Encode(errorResponse)
}

// apiGetNodeByDatacenterNodeID handles the API endpoint for getting a node by datacenter node ID
func (ui *noderegistryUI) apiGetNodeByDatacenterNodeID(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	datacenterNodeID := r.PathValue("datacenter_node_id")

	// Validate parameter
	if datacenterNodeID == "" {
		ui.sendJSONError(w, "datacenter_node_id path parameter is required", http.StatusBadRequest, map[string]interface{}{
			"datacenter_node_id": datacenterNodeID,
		})
		return
	}

	// Query for the node
	result, err := ui.store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: datacenterNodeID})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			ui.sendJSONError(w, fmt.Sprintf("Node not found: %s", datacenterNodeID), http.StatusNotFound, map[string]interface{}{
				"datacenter_node_id": datacenterNodeID,
			})
			return
		}
		ui.sendJSONError(w, fmt.Sprintf("Failed to query node: %v", err), http.StatusInternalServerError, map[string]interface{}{
			"datacenter_node_id": datacenterNodeID,
		})
		return
	}

	// Success response
	response := map[string]interface{}{
		"node":               result.DatacenterNode,
		"datacenter_node_id": datacenterNodeID,
		"timestamp":          time.Now().UTC(),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		ui.sendJSONError(w, "Failed to encode response", http.StatusInternalServerError, map[string]interface{}{
			"datacenter_node_id": datacenterNodeID,
		})
		return
	}
}

// apiGetNodeByHostname handles the API endpoint for getting the latest node by hostname in a cluster
func (ui *noderegistryUI) apiGetNodeByHostname(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	clusterID := r.PathValue("cluster_id")
	hostname := r.PathValue("hostname")

	// Validate parameters
	if clusterID == "" {
		ui.sendJSONError(w, "cluster_id path parameter is required", http.StatusBadRequest, map[string]interface{}{
			"cluster_id": clusterID,
			"hostname":   hostname,
		})
		return
	}
	if hostname == "" {
		ui.sendJSONError(w, "hostname path parameter is required", http.StatusBadRequest, map[string]interface{}{
			"cluster_id": clusterID,
			"hostname":   hostname,
		})
		return
	}

	// Query for the node
	result, err := ui.store.getNodeByHostname(ctx, getNodeByHostnameArgs{
		ClusterID: clusterID,
		Hostname:  hostname,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			ui.sendJSONError(w, fmt.Sprintf("Node not found: %s in cluster %s", hostname, clusterID), http.StatusNotFound, map[string]interface{}{
				"cluster_id": clusterID,
				"hostname":   hostname,
			})
			return
		}
		ui.sendJSONError(w, fmt.Sprintf("Failed to query node: %v", err), http.StatusInternalServerError, map[string]interface{}{
			"cluster_id": clusterID,
			"hostname":   hostname,
		})
		return
	}

	// Success response
	response := map[string]interface{}{
		"node":       result.DatacenterNode,
		"cluster_id": clusterID,
		"hostname":   hostname,
		"timestamp":  time.Now().UTC(),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		ui.sendJSONError(w, "Failed to encode response", http.StatusInternalServerError, map[string]interface{}{
			"cluster_id": clusterID,
			"hostname":   hostname,
		})
		return
	}
}

type syncHistoryRun struct {
	WorkflowID     string  `json:"workflow_id"`
	RunID          string  `json:"run_id"`
	Status         string  `json:"status"`
	StartTime      string  `json:"start_time"`
	CloseTime      *string `json:"close_time,omitempty"`
	FailureMessage *string `json:"failure_message,omitempty"`
}

type syncHistoryResponse struct {
	Runs      []syncHistoryRun `json:"runs"`
	From      string           `json:"from"`
	To        string           `json:"to"`
	Timestamp string           `json:"timestamp"`
}

func (ui *noderegistryUI) apiSyncHistory(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()

	fromStr := r.URL.Query().Get("from")
	toStr := r.URL.Query().Get("to")
	limitStr := r.URL.Query().Get("limit")

	from := now.Add(-48 * time.Hour)
	if fromStr != "" {
		parsed, err := time.Parse(time.RFC3339, fromStr)
		if err != nil {
			ui.sendJSONError(w, fmt.Sprintf("invalid 'from': %v", err), http.StatusBadRequest, nil)
			return
		}
		from = parsed
	}

	to := now
	if toStr != "" {
		parsed, err := time.Parse(time.RFC3339, toStr)
		if err != nil {
			ui.sendJSONError(w, fmt.Sprintf("invalid 'to': %v", err), http.StatusBadRequest, nil)
			return
		}
		to = parsed
	}

	limit := 50
	if limitStr != "" {
		parsed, err := strconv.Atoi(limitStr)
		if err != nil || parsed <= 0 {
			ui.sendJSONError(w, "invalid 'limit': must be a positive integer", http.StatusBadRequest, nil)
			return
		}
		if parsed > 200 {
			parsed = 200
		}
		limit = parsed
	}

	tc := temporalutil.ClientFromContext(r.Context())
	query := fmt.Sprintf(
		`WorkflowType = "%s" AND StartTime >= "%s" AND StartTime <= "%s"`,
		PopulateNodeRegistryWorkflowType,
		from.Format(time.RFC3339),
		to.Format(time.RFC3339),
	)
	resp, err := tc.ListWorkflow(r.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query:    query,
		PageSize: int32(limit),
	})
	if err != nil {
		ui.sendJSONError(w, fmt.Sprintf("failed to list workflow executions: %v", err), http.StatusInternalServerError, nil)
		return
	}

	runs := make([]syncHistoryRun, 0, len(resp.Executions))
	for _, exec := range resp.Executions {
		run := syncHistoryRun{
			WorkflowID: exec.Execution.GetWorkflowId(),
			RunID:      exec.Execution.GetRunId(),
			Status:     enums.WorkflowExecutionStatus_name[int32(exec.Status)],
		}
		if exec.StartTime != nil {
			run.StartTime = exec.StartTime.AsTime().UTC().Format(time.RFC3339)
		}
		if exec.CloseTime != nil {
			ct := exec.CloseTime.AsTime().UTC().Format(time.RFC3339)
			run.CloseTime = &ct
		}
		runs = append(runs, run)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(syncHistoryResponse{
		Runs:      runs,
		From:      from.Format(time.RFC3339),
		To:        to.Format(time.RFC3339),
		Timestamp: now.Format(time.RFC3339),
	}); err != nil {
		ui.sendJSONError(w, "failed to encode response", http.StatusInternalServerError, nil)
	}
}

// apiListClusters handles the API endpoint for listing all cluster IDs
func (ui *noderegistryUI) apiListClusters(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Query the database for all cluster IDs
	clusterIDs, err := ui.store.getClusterIDs(ctx)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		errorResponse := map[string]interface{}{
			"error":     fmt.Sprintf("Failed to query cluster IDs: %v", err),
			"timestamp": time.Now().UTC(),
		}
		json.NewEncoder(w).Encode(errorResponse)
		return
	}

	// Success response
	response := map[string]interface{}{
		"clusters":  clusterIDs,
		"count":     len(clusterIDs),
		"timestamp": time.Now().UTC(),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		errorResponse := map[string]interface{}{
			"error":     "Failed to encode response",
			"timestamp": time.Now().UTC(),
		}
		json.NewEncoder(w).Encode(errorResponse)
		return
	}
}
