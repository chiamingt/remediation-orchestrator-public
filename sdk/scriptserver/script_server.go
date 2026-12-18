// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/highlight"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/toposort"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/client"
)

type ScriptServer struct {
	m *core.Maestro

	logger            *slog.Logger
	temporalUIBaseURL string
	grafanaBasePath   string
	authorizer        authz.Authorizer

	dynamicConfigFetcher  scriptworkflow.DynamicConfigFetcher
	dynamicRuntimeBuilder scriptworkflow.RuntimeBuilder
	workflowAnalyzer      *scriptworkflow.WorkflowAnalyzer
}

// runtimeForRequest returns the runtime used to load scripts. The default
// tenant uses the global Remediation Orchestrator runtime (which the static loader populated
// at startup). Non-default tenants get a per-tenant runtime built fresh from
// the tenant's TOML config, so scripts that invoke module functions at top
// level (e.g. slurm.on_drain_node) can run during validation.
func (ss *ScriptServer) runtimeForRequest(ctx context.Context) (*scriptrt.Runtime, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if tenantUUID == tenant.DefaultTenantUUID {
		return ss.m.Runtime, nil
	}
	if ss.dynamicConfigFetcher == nil || ss.dynamicRuntimeBuilder == nil {
		return nil, fmt.Errorf("no tenant runtime builder configured but request is for non-default tenant %q", tenantUUID)
	}
	cfg, err := ss.dynamicConfigFetcher(ctx, tenantUUID.String(), tenant.ConfigRef{})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch dynamic config for tenant %q: %w", tenantUUID, err)
	}
	return ss.dynamicRuntimeBuilder(cfg)
}

// AddNewScriptsBatchRequest is the request body for POST /api/v1/script/batch.
type AddNewScriptsBatchRequest struct {
	Scripts []AddNewScriptsBatchScript `json:"scripts"`
}

type AddNewScriptsBatchScript struct {
	Name    string `json:"name"`
	Content string `json:"content"`
}

type AddNewScriptsBatchResponse struct {
	Applied []string `json:"applied"`
}

// reservedScriptNameChecker is implemented by the smokescripts overlay store to
// report script names reserved for embedded smoke-test scripts. Defined at the
// point of use so the script server doesn't depend on the overlay's concrete
// type (and gracefully skips the check for stores that don't provide it).
type reservedScriptNameChecker interface {
	IsReservedScriptName(name string) bool
}

// isReservedScriptName reports whether name is reserved by an embedded
// smoke-test script. Uploading such a name would let the overlay shadow the
// stored script on read, so the create/batch handlers reject it.
func (ss *ScriptServer) isReservedScriptName(name string) bool {
	rc, ok := ss.m.Store.(reservedScriptNameChecker)
	return ok && rc.IsReservedScriptName(name)
}

// @Summary Add Scripts (Batch)
// @Description Uploads multiple scripts atomically. The server parses load() deps, validates all scripts, topo-sorts in-batch dependencies, and persists in order. If any script fails validation, the entire batch is rejected. Dependencies not present in the batch must already exist in storage.
// @Tags scripts
// @Accept  json
// @Produce  json
// @Param body body AddNewScriptsBatchRequest true "Batch of scripts"
// @Success 200 {object} AddNewScriptsBatchResponse "OK"
// @Failure 400 {string} string "Bad Request"
// @Failure 409 {string} string "Conflict"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/batch [post]
func (ss *ScriptServer) addNewScriptsBatch(w http.ResponseWriter, r *http.Request) {
	user := router.UserFromRequest(r)

	var req AddNewScriptsBatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("invalid JSON: %v", err), http.StatusBadRequest)
		return
	}
	if len(req.Scripts) == 0 {
		http.Error(w, "no scripts provided", http.StatusBadRequest)
		return
	}

	contentsByName := make(map[string]string, len(req.Scripts))
	deps := make(map[string][]string, len(req.Scripts))
	for _, s := range req.Scripts {
		name := strings.TrimSpace(s.Name)
		if name == "" {
			http.Error(w, "script name must be non-empty", http.StatusBadRequest)
			return
		}
		if !strings.HasSuffix(name, ".star") {
			http.Error(w, fmt.Sprintf("filename %q must have .star extension", name), http.StatusBadRequest)
			return
		}
		if ss.isReservedScriptName(name) {
			http.Error(w, fmt.Sprintf("script name %q is reserved for an embedded smoke test", name), http.StatusBadRequest)
			return
		}
		if strings.Count(name, ".") != 1 {
			http.Error(w, fmt.Sprintf("filename %q must have exactly one period", name), http.StatusBadRequest)
			return
		}
		if _, exists := contentsByName[name]; exists {
			http.Error(w, fmt.Sprintf("duplicate script name %q in batch", name), http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(s.Content) == "" {
			http.Error(w, fmt.Sprintf("script %q content must be non-empty", name), http.StatusBadRequest)
			return
		}
		contentsByName[name] = s.Content

		depNames, err := scriptrt.ExtractLoadScriptNames(name, s.Content)
		if err != nil {
			http.Error(w, fmt.Sprintf("script %q: %v", name, err), http.StatusBadRequest)
			return
		}
		for _, dep := range depNames {
			if dep == name {
				http.Error(w, fmt.Sprintf("script %q cannot load itself", name), http.StatusBadRequest)
				return
			}
		}
		deps[name] = depNames
	}

	externalDepIDs := make(map[string]uuid.UUID)
	for name, depNames := range deps {
		for _, dep := range depNames {
			if _, inBatch := contentsByName[dep]; inBatch {
				continue
			}
			if _, done := externalDepIDs[dep]; done {
				continue
			}
			latest, err := ss.m.Store.GetLatestVersionOfScript(r.Context(), dep)
			if err != nil {
				http.Error(w, fmt.Sprintf("script %q depends on missing script %q: %v", name, dep, err), http.StatusBadRequest)
				return
			}
			externalDepIDs[dep] = latest.ID
		}
	}

	order, err := toposort.Sort(deps)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	runtime, err := ss.runtimeForRequest(r.Context())
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get script runtime: %v", err), http.StatusInternalServerError)
		return
	}

	batchSource := func(_ context.Context, scriptName string) (*scriptrt.Script, error) {
		if c, ok := contentsByName[scriptName]; ok {
			return &scriptrt.Script{
				ID:             uuid.New(),
				CreatedAt:      time.Now(),
				Name:           scriptName,
				Contents:       c,
				ContentsSHA256: scriptrt.ContentsToHash(c),
			}, nil
		}
		if id, ok := externalDepIDs[scriptName]; ok {
			return ss.m.Store.GetScript(r.Context(), id)
		}
		return ss.m.Store.GetLatestVersionOfScript(r.Context(), scriptName)
	}

	scriptsNeedingWrite := make(map[string]struct{}, len(contentsByName))
	latestIDs := make(map[string]uuid.UUID, len(contentsByName))
	desiredEdgesByName := make(map[string][]scriptrt.DependencyEdge, len(contentsByName))
	for _, name := range order {
		content := contentsByName[name]
		contentHash := scriptrt.ContentsToHash(content)

		validationScript := &scriptrt.Script{
			ID:             uuid.New(),
			CreatedAt:      time.Now(),
			Name:           name,
			Contents:       content,
			ContentsSHA256: contentHash,
		}
		_, err = runtime.LoadScript(
			validationScript,
			scriptrt.WithValidationSession(),
			scriptrt.WithScriptSource(batchSource),
		)
		if err != nil {
			http.Error(w, fmt.Sprintf("script %q failed validation: %v", name, err), http.StatusBadRequest)
			return
		}

		desiredEdges, err := ss.batchDependencyEdges(r.Context(), name, deps[name], externalDepIDs, scriptsNeedingWrite, latestIDs)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		desiredEdgesByName[name] = desiredEdges

		latest, err := ss.m.Store.GetLatestVersionOfScript(r.Context(), name)
		if err != nil && !errors.Is(err, store.ErrRowNotFound) {
			http.Error(w, fmt.Sprintf("script %q: %v", name, err), http.StatusInternalServerError)
			return
		}
		if err != nil {
			scriptsNeedingWrite[name] = struct{}{}
			continue
		}

		currentEdges, err := ss.m.Store.GetScriptDependencies(r.Context(), latest.ID)
		if err != nil {
			http.Error(w, fmt.Sprintf("script %q: failed to get current dependencies: %v", name, err), http.StatusInternalServerError)
			return
		}
		if latest.ContentsSHA256 == contentHash && scriptrt.DependencyEdgesEqual(currentEdges, desiredEdges) {
			latestIDs[name] = latest.ID
			continue
		}
		scriptsNeedingWrite[name] = struct{}{}
	}

	writes := make([]store.ScriptWrite, 0, len(order))
	for _, name := range order {
		if _, ok := scriptsNeedingWrite[name]; !ok {
			continue
		}

		latestPercentage, err := ss.resolveLatestTrafficPercentage(r.Context(), name)
		if err != nil {
			http.Error(w, fmt.Sprintf("script %q: %v", name, err), http.StatusInternalServerError)
			return
		}

		writes = append(writes, store.ScriptWrite{
			ScriptName:              name,
			ScriptContents:          contentsByName[name],
			DependencyEdges:         desiredEdgesByName[name],
			LatestTrafficPercentage: latestPercentage,
		})
	}

	if len(writes) > 0 {
		persistedScripts, err := ss.m.Store.WriteScriptsAtomically(r.Context(), writes, user)
		if err != nil {
			writeScriptMutationError(w, err)
			return
		}

		for _, script := range persistedScripts {
			session, err := scriptrt.LoadScriptWithPinnedDependencies(r.Context(), runtime, ss.m.Store, script)
			if err != nil {
				http.Error(w, fmt.Sprintf("script %q: failed to load: %v", script.Name, err), http.StatusInternalServerError)
				return
			}
			if err := core.PersistEntrypoints(r.Context(), ss.m.Store, session); err != nil {
				writeScriptMutationError(w, fmt.Errorf("script %q: failed to persist entrypoints: %w", script.Name, err))
				return
			}
		}
	}

	resp := AddNewScriptsBatchResponse{
		Applied: order,
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		ss.logger.Error("failed to encode batch response", "error", err)
	}
}

func (ss *ScriptServer) batchDependencyEdges(ctx context.Context, scriptName string, depNames []string, externalDepIDs map[string]uuid.UUID, scriptsNeedingWrite map[string]struct{}, latestIDs map[string]uuid.UUID) ([]scriptrt.DependencyEdge, error) {
	edges := make([]scriptrt.DependencyEdge, len(depNames))
	for i, depName := range depNames {
		edge := scriptrt.DependencyEdge{Name: depName}
		if id, ok := externalDepIDs[depName]; ok {
			edge.DependencyScriptID = id
		} else if _, willWrite := scriptsNeedingWrite[depName]; !willWrite {
			if id, ok := latestIDs[depName]; ok {
				edge.DependencyScriptID = id
			} else {
				latest, err := ss.m.Store.GetLatestVersionOfScript(ctx, depName)
				if err != nil {
					return nil, fmt.Errorf("script %q: failed to resolve dependency %q: %w", scriptName, depName, err)
				}
				edge.DependencyScriptID = latest.ID
			}
		}
		edges[i] = edge
	}
	return edges, nil
}

// resolveLatestTrafficPercentage determines what traffic percentage a newly
// created "latest" script version should receive based on the current
// blue-green deployment state. Returns nil if no blue/green config exists yet
// (i.e. no green deployment should be created for a brand-new script).
func (ss *ScriptServer) resolveLatestTrafficPercentage(ctx context.Context, scriptName string) (*int, error) {
	stable, latest, err := ss.m.Store.GetStableAndLatestVersions(ctx, scriptName)
	if err != nil {
		return nil, fmt.Errorf("failed to get stable and latest versions: %w", err)
	}
	if latest != nil {
		p := latest.Config.TrafficPercentage
		return &p, nil
	}
	if stable != nil {
		p := 100 - stable.Config.TrafficPercentage
		return &p, nil
	}
	return nil, nil
}

func NewScriptServer(
	log *slog.Logger,
	workflowLogsBaseURL string,
	temporalUIBaseURL string,
	m *core.Maestro,
	dynamicConfigFetcher scriptworkflow.DynamicConfigFetcher,
	runtimeBuilder scriptworkflow.RuntimeBuilder,
	opts ...scriptworkflow.WorkflowRunnerOption,
) (*ScriptServer, error) {
	ss := &ScriptServer{
		m:                     m,
		logger:                log,
		temporalUIBaseURL:     temporalUIBaseURL,
		grafanaBasePath:       workflowLogsBaseURL,
		dynamicConfigFetcher:  dynamicConfigFetcher,
		dynamicRuntimeBuilder: runtimeBuilder,
		workflowAnalyzer:      scriptworkflow.NewWorkflowAnalyzer(log, m.Runtime, runtimeBuilder),
	}

	runner, err := scriptworkflow.NewWorkflowRunner(
		m.Runtime, m.Store, workflowLogsBaseURL, m.Worker,
		dynamicConfigFetcher,
		runtimeBuilder,
		opts...,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create script workflow runner: %w", err)
	}

	// Register the workflow definition
	m.Worker.RegisterWorkflow(core.ScriptWorkflowName, runner.GetScriptWorkflowDefinition())
	m.Worker.RegisterWorkflow(core.CoordinatorWorkflowName, m.GetCoordinatorWorkflowDefinition(runner.ResolveRuntime))

	// Register bulk restart workflow and activity
	m.Worker.RegisterWorkflow(BulkRestartWorkflowName, BulkRestartWorkflow)
	bulkRestartActivity := NewBulkRestartSignalActivity()
	m.Worker.RegisterActivity("scriptserver-bulk-restart-signal", bulkRestartActivity.Execute)

	// Register bulk cancel workflow and activity
	m.Worker.RegisterWorkflow(BulkCancelWorkflowName, BulkCancelWorkflow)
	bulkCancelActivity := NewBulkCancelActivity()
	m.Worker.RegisterActivity("scriptserver-bulk-cancel", bulkCancelActivity.Execute)

	// Register bulk terminate workflow and activity
	m.Worker.RegisterWorkflow(BulkTerminateWorkflowName, BulkTerminateWorkflow)
	bulkTerminateActivity := NewBulkTerminateActivity()
	m.Worker.RegisterActivity("scriptserver-bulk-terminate", bulkTerminateActivity.Execute)

	return ss, nil
}

func (ss *ScriptServer) RegisterRoutes(m *authz.AuthorizedMux) {
	ss.authorizer = m.Authorizer()

	// HTML endpoints for script explorer
	m.HandleFunc("GET /script", rbac.ScopeScriptRead, ss.getScripts)
	m.HandleFunc("GET /script/{name}", rbac.ScopeScriptRead, ss.getScriptVersions)
	m.HandleFunc("GET /script/{name}/{id}", rbac.ScopeScriptRead, ss.getScriptByVersion)

	// debug and timeline react apps
	m.HandleFunc("GET /script/analysis", rbac.ScopeScriptRead, ss.workflowAnalysisPageHandler("Workflow Analysis", "split"))
	m.HandleFunc("GET /script/debug", rbac.ScopeScriptRead, ss.workflowAnalysisPageHandler("Workflow Debug", "debugger"))
	m.HandleFunc("GET /script/timeline", rbac.ScopeScriptRead, ss.workflowAnalysisPageHandler("Workflow Timeline", "timeline"))

	// API v1 endpoints
	m.HandleFunc("POST /api/v1/script/batch", rbac.ScopeScriptWrite, ss.addNewScriptsBatch)
	m.HandleFunc("GET /api/v1/scripts", rbac.ScopeScriptRead, ss.getScriptsListAPI)
	m.HandleFunc("GET /api/v1/scripts/{name}/versions", rbac.ScopeScriptRead, ss.getScriptVersionsAPI)
	m.HandleFunc("GET /api/v1/scripts/{name}/deletion-summary", rbac.ScopeScriptAdmin, ss.getScriptDeletionSummary)
	m.HandleFunc("GET /api/v1/script/version/by-id/{id}", rbac.ScopeScriptRead, ss.getScriptByVersionIDAPI)
	m.HandleFunc("POST /api/v1/script/{name}", rbac.ScopeScriptWrite, ss.addNewScript)
	m.HandleFunc("GET /api/v1/script/{name}/workflow/status", rbac.ScopeScriptRead, ss.getWorkflowStatus)
	m.HandleFunc("GET /api/v1/script/{name}/{function}/workflow/query", rbac.ScopeScriptRead, ss.queryWorkflow)
	m.HandleFunc("GET /api/v1/script/{name}", rbac.ScopeScriptRead, ss.getLatestScriptJSON)
	m.HandleFunc("DELETE /api/v1/script/{name}", rbac.ScopeScriptAdmin, ss.deleteScript)
	m.HandleFunc("GET /api/v1/script/debug", rbac.ScopeScriptRead, ss.getWorkflowAnalysisHandler)
	m.HandleFunc("GET /api/v1/script/debug/download", rbac.ScopeScriptRead, ss.downloadWorkflowAnalysisHandler)
	m.HandleFunc("POST /api/v1/script/{name}/{function}", rbac.ScopeWorkflowOperate, httpresponse.Handler(ss.logger, ss.executeScriptEntrypoint))
	m.HandleFunc("POST /api/v1/script/command", rbac.ScopeWorkflowOperate, ss.sendWorkflowCommand)
	m.HandleFunc("POST /api/v1/workflow/cancel", rbac.ScopeWorkflowOperate, httpresponse.Handler(ss.logger, ss.cancelWorkflow))
	m.HandleFunc("POST /api/v1/script/{id}/tags", rbac.ScopeScriptAdmin, ss.updateScriptTags)

	// Blue-green deployment endpoints
	m.HandleFunc("POST /api/v1/script/version/{id}/update-percentage", rbac.ScopeScriptAdmin, ss.updateVersionPercentage)
	m.HandleFunc("POST /api/v1/scripts/{name}/clear-stable", rbac.ScopeScriptAdmin, ss.clearStableDesignation)

	// Bulk workflow operations endpoints
	m.HandleFunc("POST /api/v1/script/bulk_restart_workflow", rbac.ScopeWorkflowOperate, ss.startBulkRestartWorkflow)
	m.HandleFunc("GET /api/v1/script/bulk_restart_workflow/{workflow_id}", rbac.ScopeWorkflowOperate, ss.queryBulkRestartWorkflow)
	m.HandleFunc("POST /api/v1/script/bulk_cancel_workflow", rbac.ScopeWorkflowOperate, ss.startBulkCancelWorkflow)
	m.HandleFunc("GET /api/v1/script/bulk_cancel_workflow/{workflow_id}", rbac.ScopeWorkflowOperate, ss.queryBulkCancelWorkflow)
	m.HandleFunc("POST /api/v1/script/bulk_terminate_workflow", rbac.ScopeWorkflowTerminate, ss.startBulkTerminateWorkflow)
	m.HandleFunc("GET /api/v1/script/bulk_terminate_workflow/{workflow_id}", rbac.ScopeWorkflowTerminate, ss.queryBulkTerminateWorkflow)
}

//go:embed templates/*
var templateFS embed.FS

// @Summary Get Script (JSON)
// @Description Retrieves the latest version of a specified script as JSON.
// @Tags scripts
// @Produce  json
// @Param name path string true "Script Name"
// @Success 200 {object} scriptrt.Script "OK"
// @Failure 400 {string} string "Bad Request"
// @Failure 404 {string} string "Not Found"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/{name} [get]
func (ss *ScriptServer) getLatestScriptJSON(w http.ResponseWriter, r *http.Request) {
	scriptName := r.PathValue("name")
	if scriptName == "" {
		http.Error(w, "must provide script name", http.StatusBadRequest)
		return
	}

	script, err := ss.m.Store.GetLatestVersionOfScript(r.Context(), scriptName)
	if err != nil {
		if errors.Is(err, store.ErrRowNotFound) {
			http.Error(w, "script not found", http.StatusNotFound)
		} else {
			http.Error(w, fmt.Sprintf("Failed to get script: %v", err), http.StatusInternalServerError)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(script); err != nil {
		// Log the error internally, as the header/status might already be sent.
		ss.logger.Error("Failed to encode script to JSON", "error", err, "scriptName", scriptName)
		// Attempt to send an error response if headers not yet sent
		http.Error(w, "Failed to encode response", http.StatusInternalServerError)
	}
}

// @Summary Delete Script
// @Description Deletes all versions of a script with the specified name.
// @Tags scripts
// @Produce  json
// @Param name path string true "Script Name"
// @Success 204 "No Content"
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/{name} [delete]
func (ss *ScriptServer) deleteScript(w http.ResponseWriter, r *http.Request) {
	scriptName := r.PathValue("name")
	if scriptName == "" {
		http.Error(w, "must provide script name", http.StatusBadRequest)
		return
	}

	// Extract user from request
	archivedBy := router.UserFromRequest(r)

	err := ss.m.Store.ArchiveScriptsByName(r.Context(), scriptName, archivedBy)
	if err != nil {
		if errors.Is(err, store.ErrRowNotFound) {
			http.Error(w, "script not found", http.StatusNotFound)
		} else if errors.Is(err, store.ErrScriptsManaged) {
			writeScriptMutationError(w, err)
		} else {
			http.Error(w, fmt.Sprintf("Failed to delete script: %v", err), http.StatusInternalServerError)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// @Summary Get Script Deletion Summary
// @Description Lists workflow registrations that would be removed with a script.
// @Tags scripts
// @Produce json
// @Param name path string true "Script Name"
// @Success 200 {object} store.ScriptDeletionSummary
// @Failure 400 {string} string "Bad Request"
// @Failure 404 {string} string "Not Found"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/scripts/{name}/deletion-summary [get]
func (ss *ScriptServer) getScriptDeletionSummary(w http.ResponseWriter, r *http.Request) {
	scriptName := r.PathValue("name")
	if scriptName == "" {
		http.Error(w, "must provide script name", http.StatusBadRequest)
		return
	}

	summary, err := ss.m.Store.GetScriptDeletionSummary(r.Context(), scriptName)
	if err != nil {
		if errors.Is(err, store.ErrRowNotFound) {
			http.Error(w, "script not found", http.StatusNotFound)
		} else {
			http.Error(w, fmt.Sprintf("failed to get script deletion summary: %v", err), http.StatusInternalServerError)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(summary); err != nil {
		ss.logger.Error("failed to encode script deletion summary", "error", err, "scriptName", scriptName)
	}
}

// @Summary Add New Script
// @Description Adds a new script to the store.
// @Tags scripts
// @Accept  text/plain
// @Produce  json
// @Param name path string true "Script Name"
// @Param body body string true "Script Content"
// @Success 200 {object} map[string]interface{} "OK"
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/{name} [post]
func (ss *ScriptServer) addNewScript(w http.ResponseWriter, r *http.Request) {
	filename := r.PathValue("name")
	if filename == "" {
		http.Error(w, "must provide filename", http.StatusBadRequest)
		return
	}

	// Check that the filename has the correct format: name-of-script.star
	if !strings.HasSuffix(filename, ".star") {
		http.Error(w, "filename must have .star extension", http.StatusBadRequest)
		return
	}

	// Reject names reserved for embedded smoke-test scripts; otherwise the
	// overlay would shadow the stored script on read.
	if ss.isReservedScriptName(filename) {
		http.Error(w, fmt.Sprintf("script name %q is reserved for an embedded smoke test", filename), http.StatusBadRequest)
		return
	}

	// Check that there's only one period in the filename
	if strings.Count(filename, ".") != 1 {
		http.Error(w, "filename must be in the format 'name-of-script.star' with exactly one period", http.StatusBadRequest)
		return
	}

	// Extract user from request
	createdBy := router.UserFromRequest(r)

	starlarkCodeBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer r.Body.Close()

	if len(starlarkCodeBytes) == 0 {
		http.Error(w, "must provide starlark script as body", http.StatusBadRequest)
		return
	}

	starlarkCode := string(starlarkCodeBytes)

	depScriptNames, err := scriptrt.ExtractLoadScriptNames(filename, starlarkCode)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, dep := range depScriptNames {
		if dep == filename {
			http.Error(w, fmt.Sprintf("script %q cannot load itself", filename), http.StatusBadRequest)
			return
		}
	}

	edges := make([]scriptrt.DependencyEdge, len(depScriptNames))
	depIDs := make(map[string]uuid.UUID, len(depScriptNames))
	for i, depName := range depScriptNames {
		var latestDep *scriptrt.Script
		latestDep, err = ss.m.Store.GetLatestVersionOfScript(r.Context(), depName)
		if err != nil {
			http.Error(w, fmt.Sprintf("script %q depends on missing script %q: %v", filename, depName, err), http.StatusBadRequest)
			return
		}
		edges[i] = scriptrt.DependencyEdge{Name: depName, DependencyScriptID: latestDep.ID}
		depIDs[depName] = latestDep.ID
	}

	pinnedSource := func(_ context.Context, scriptName string) (*scriptrt.Script, error) {
		if id, ok := depIDs[scriptName]; ok {
			return ss.m.Store.GetScript(r.Context(), id)
		}
		return ss.m.Store.GetLatestVersionOfScript(r.Context(), scriptName)
	}

	runtime, err := ss.runtimeForRequest(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	validationScript := &scriptrt.Script{
		ID:             uuid.New(),
		CreatedAt:      time.Now(),
		Name:           filename,
		Contents:       starlarkCode,
		ContentsSHA256: scriptrt.ContentsToHash(starlarkCode),
	}
	_, err = runtime.LoadScript(
		validationScript,
		scriptrt.WithValidationSession(),
		scriptrt.WithScriptSource(pinnedSource),
	)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	latestScript, err := ss.m.Store.GetLatestVersionOfScript(r.Context(), filename)
	if err != nil {
		if !errors.Is(err, store.ErrRowNotFound) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	} else if latestScript.ContentsSHA256 == scriptrt.ContentsToHash(starlarkCode) {
		var currentEdges []scriptrt.DependencyEdge
		currentEdges, err = ss.m.Store.GetScriptDependencies(r.Context(), latestScript.ID)
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to get current dependencies: %v", err), http.StatusInternalServerError)
			return
		}
		if scriptrt.DependencyEdgesEqual(currentEdges, edges) {
			http.Error(w, "provided starlark code is identical to current script", http.StatusBadRequest)
			return
		}
	}

	latestPercentage, err := ss.resolveLatestTrafficPercentage(r.Context(), filename)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	persistedScripts, err := ss.m.Store.WriteScriptsAtomically(r.Context(), []store.ScriptWrite{
		{
			ScriptName:              filename,
			ScriptContents:          starlarkCode,
			DependencyEdges:         edges,
			LatestTrafficPercentage: latestPercentage,
		},
	}, createdBy)
	if err != nil {
		writeScriptMutationError(w, err)
		return
	}
	script := persistedScripts[0]

	session, err := scriptrt.LoadScriptWithPinnedDependencies(r.Context(), runtime, ss.m.Store, script)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := core.PersistEntrypoints(r.Context(), ss.m.Store, session); err != nil {
		writeScriptMutationError(w, fmt.Errorf("failed to persist entrypoints: %w", err))
		return
	}
}

func writeScriptMutationError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrScriptsManaged) {
		http.Error(w, "legacy script writes are disabled for this tenant", http.StatusConflict)
		return
	}
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

// resolveWorkflowRun pins subsequent operations to the run whose tenant was checked.
// Passing an empty run ID to Temporal again could select a newer run.
func resolveWorkflowRun(ctx context.Context, workflowID, runID string) (*workflowpb.WorkflowExecutionInfo, error) {
	info, err := core.DescribeWorkflowForTenant(ctx, temporalutil.ClientFromContext(ctx), workflowID, runID)
	if errors.Is(err, core.ErrWorkflowNotInTenant) {
		return nil, &httpresponse.Error{Status: http.StatusNotFound, Message: "workflow not found"}
	}
	if err != nil {
		return nil, &httpresponse.Error{Status: http.StatusInternalServerError, Message: "Failed to describe workflow", Cause: err, LogMessage: "failed to describe workflow"}
	}
	if info.GetExecution().GetRunId() == "" {
		return nil, &httpresponse.Error{Status: http.StatusInternalServerError, Message: "workflow execution is missing a run ID"}
	}
	return info, nil
}

// @Summary Get Workflow Status
// @Description Retrieves the status of a specified workflow.
// @Tags workflows
// @Produce  json
// @Param name path string true "Script Name"
// @Param workflow_id query string true "Workflow ID"
// @Param run_id query string false "Run ID"
// @Success 200 {object} WorkflowStatusResponse
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/{name}/workflow/status [get]
func (ss *ScriptServer) getWorkflowStatus(w http.ResponseWriter, r *http.Request) {
	scriptName := r.PathValue("name")
	if scriptName == "" {
		http.Error(w, "script name must be set", http.StatusBadRequest)
		return
	}

	workflowId := r.URL.Query().Get("workflow_id")
	if workflowId == "" {
		http.Error(w, "workflow_id must be provided", http.StatusBadRequest)
		return
	}
	runId := r.URL.Query().Get("run_id") // Optional parameter

	status, shouldReturn := getWorkflowStatus(ss, r, workflowId, runId, w)
	if shouldReturn {
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(WorkflowStatusResponse{
		WorkflowID: workflowId,
		RunID:      runId,
		Status:     status,
	})
}

// @Summary Query Workflow
// @Description Queries a specified workflow for a given script and function.
// @Tags workflows
// @Produce  json
// @Param name path string true "Script Name"
// @Param function path string true "Script Function"
// @Param workflow_id query string true "Workflow ID"
// @Param run_id query string false "Run ID"
// @Success 200 {object} WorkflowQueryResponse "OK"
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/{name}/{function}/workflow/query [get]
func (ss *ScriptServer) queryWorkflow(w http.ResponseWriter, r *http.Request) {
	scriptName, scriptFunction := r.PathValue("name"), r.PathValue("function")
	if scriptName == "" {
		http.Error(w, "invalid or missing script name", http.StatusBadRequest)
		return
	}
	if scriptFunction == "" {
		http.Error(w, "script function must be set", http.StatusBadRequest)
		return
	}

	workflowId, runId := r.URL.Query().Get("workflow_id"), r.URL.Query().Get("run_id")
	if workflowId == "" {
		http.Error(w, "workflow_id must be provided", http.StatusBadRequest)
		return
	}

	status, shouldReturn := getWorkflowStatus(ss, r, workflowId, runId, w)
	if shouldReturn {
		return
	}

	var queryResult any
	encodedValue, err := temporalutil.ClientFromContext(r.Context()).QueryWorkflow(r.Context(), workflowId, runId, fmt.Sprintf("%s:%s", scriptFunction, scriptrt.WorkFlowQueryName))
	if err != nil || encodedValue.Get(&queryResult) != nil {
		http.Error(w, fmt.Sprintf("Failed to query or decode workflow: %v", err), http.StatusInternalServerError)
		return
	}

	response := WorkflowQueryResponse{
		WorkflowID:  workflowId,
		RunID:       runId,
		QueryResult: queryResult,
		Status:      status,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(response); err != nil {
		http.Error(w, fmt.Sprintf("Error writing response: %v", err), http.StatusInternalServerError)
	}
}

func (ss *ScriptServer) describeWorkflowForTenant(w http.ResponseWriter, r *http.Request, workflowID, runID string) (*workflowpb.WorkflowExecutionInfo, bool) {
	ctx := r.Context()
	info, err := core.DescribeWorkflowForTenant(ctx, temporalutil.ClientFromContext(ctx), workflowID, runID)
	if err != nil {
		if errors.Is(err, core.ErrWorkflowNotInTenant) {
			http.Error(w, "workflow not found", http.StatusNotFound)
		} else {
			http.Error(w, fmt.Sprintf("Failed to describe workflow: %v", err), http.StatusInternalServerError)
		}
		return nil, false
	}
	return info, true
}

func getWorkflowStatus(ss *ScriptServer, r *http.Request, workflowId string, runId string, w http.ResponseWriter) (string, bool) {
	info, ok := ss.describeWorkflowForTenant(w, r, workflowId, runId)
	if !ok {
		return "", true
	}
	status := enums.WorkflowExecutionStatus_name[int32(info.Status)]
	if status == "" {
		http.Error(w, "Invalid workflow status", http.StatusInternalServerError)
		return "", true
	}
	return status, false
}

const maxEntrypointRequestBytes = 1 << 20 // 1MB

// @Summary Execute Script Entrypoint
// @Description Executes a specified script and function with provided arguments.
// @Tags scripts
// @Accept  json
// @Produce  json
// @Param name path string true "Script Name"
// @Param function path string true "Script Function"
// @Param body body object true "Function Arguments"
// @Success 202 {object} map[string]interface{} "Accepted"
// @Failure 400 {object} httpresponse.Body "Bad Request"
// @Failure 413 {object} httpresponse.Body "Request Entity Too Large"
// @Failure 429 {object} httpresponse.Body "Too Many Requests"
// @Failure 500 {object} httpresponse.Body "Internal Server Error"
// @Failure 503 {object} httpresponse.Body "Service Unavailable"
// @Router /api/v1/script/{name}/{function} [post]
func (ss *ScriptServer) executeScriptEntrypoint(w http.ResponseWriter, r *http.Request) error {
	scriptName := r.PathValue("name")
	if scriptName == "" {
		return &httpresponse.Error{Status: http.StatusBadRequest, Message: "script name must be set"}
	}

	entrypoints, err := ss.m.Store.GetLatestEntrypoints(r.Context(), scriptrt.EntrypointTypeHTTP)
	if err != nil {
		return &httpresponse.Error{Status: http.StatusInternalServerError, Message: "Failed to get entrypoints", Cause: err, LogMessage: "failed to get entrypoints"}
	}

	var entrypoint *scriptrt.Entrypoint
	for _, e := range entrypoints {
		if e.ScriptName() == scriptName && e.Name() == r.PathValue("function") {
			entrypoint = e
			break
		}
	}

	if entrypoint == nil {
		return &httpresponse.Error{Status: http.StatusBadRequest, Message: fmt.Sprintf("entrypoint for %s/%s not found", scriptName, r.PathValue("function"))}
	}

	inputBuf, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxEntrypointRequestBytes))
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return &httpresponse.Error{Status: http.StatusRequestEntityTooLarge, Message: fmt.Sprintf("request body exceeds %d bytes", maxBytesErr.Limit)}
		}
		return &httpresponse.Error{Status: http.StatusBadRequest, Message: "Failed to read request body", Cause: err, LogMessage: "failed to read request body"}
	}

	var rawArgs map[string]any
	err = json.Unmarshal(inputBuf, &rawArgs)
	if err != nil {
		return &httpresponse.Error{Status: http.StatusBadRequest, Message: "Invalid JSON arguments"}
	}

	// Reject null numeric HTTP inputs before the runtime can coerce them to zero.
	for name, argType := range entrypoint.ArgTypes().Args {
		if value, provided := rawArgs[name]; provided && value == nil && (argType.Type == "int" || argType.Type == "float") {
			return &httpresponse.Error{Status: http.StatusBadRequest, Message: fmt.Sprintf("argument %s must be %s, got null", name, argType.Type)}
		}
	}

	clusterID := r.Header.Get("X-Maestro-Cluster-ID")
	datacenterID := r.Header.Get("X-Maestro-Datacenter-ID")
	userID := router.UserFromRequest(r)

	opts := []core.ExecuteWorkflowOption{
		core.WithClusterID(clusterID),
		core.WithDatacenterID(datacenterID),
		core.WithCreatedBy(userID),
	}

	req := core.WorkflowExecutionRequest{
		TaskQueue:    ss.m.Worker.TaskQueue(),
		ScriptName:   entrypoint.ScriptName(),
		WorkflowName: entrypoint.WorkflowName(),
		WorkflowID:   fmt.Sprintf("http/%s", uuid.New().String()),
		Args:         rawArgs,
		Options:      opts,
	}

	workflowRun, err := ss.m.ExecuteWorkflow(r.Context(), req)
	if err != nil {
		var invalid *scriptrt.WorkflowArgumentError
		switch {
		case errors.Is(err, core.ErrMaxConcurrencyExceeded):
			return &httpresponse.Error{Status: http.StatusTooManyRequests, Message: core.ErrMaxConcurrencyExceeded.Error()}
		case errors.Is(err, core.ErrCircuitBreakerOpen):
			return &httpresponse.Error{Status: http.StatusTooManyRequests, Message: core.ErrCircuitBreakerOpen.Error()}
		case errors.As(err, &invalid):
			return &httpresponse.Error{Status: http.StatusBadRequest, Message: invalid.Message}
		case errors.Is(err, core.ErrEntrypointDisabled):
			return &httpresponse.Error{Status: http.StatusServiceUnavailable, Message: core.ErrEntrypointDisabled.Error()}
		default:
			return &httpresponse.Error{Status: http.StatusInternalServerError, Message: "Failed to start workflow", Cause: err, LogMessage: "failed to start workflow"}
		}
	}

	return httpresponse.WriteJSON(w, http.StatusAccepted, map[string]string{"workflow_id": workflowRun.GetID()})
}

type WorkflowQueryResponse struct {
	WorkflowID  string `json:"workflow_id"` // ID of the workflow
	RunID       string `json:"run_id"`      // ID of the workflow run
	QueryResult any    `json:"queryResult"` // Result of the workflow query
	Status      string `json:"status"`      // Status of the workflow
} // @name WorkflowQueryResponse

type WorkflowStatusResponse struct {
	WorkflowID string `json:"workflow_id"` // ID of the workflow
	RunID      string `json:"run_id"`      // ID of the workflow run
	Status     string `json:"status"`      // Status of the workflow
} // @name WorkflowStatusResponse

type ScriptDetailsResponse struct {
	Scripts    []templateScript `json:"scripts"` // List of script objects
	ScriptName string           `json:"name"`    // Name of the script
	Title      string           `json:"title"`   // Title of the response
} // @name ScriptDetailsResponse

type ScriptListResponse struct {
	Scripts []templateScript `json:"scripts"` // List of script objects
	Title   string           `json:"title"`   // Title of the response
} // @name ScriptListResponse

type templateScript struct {
	Name                string        `json:"name"`
	CreatedAt           time.Time     `json:"created_at"`
	ID                  uuid.UUID     `json:"id"`
	ContentsSHA256      string        `json:"contents_sha256"`
	Contents            template.HTML `json:"contents"`
	CreatedBy           string        `json:"created_by"`
	Designation         string        `json:"designation"`
	TrafficPercentage   int           `json:"traffic_percentage"`
	ActiveWorkflowCount int           `json:"active_workflow_count"`
	Tags                []string      `json:"tags"`
}

func scriptsToTemplateScripts(scripts []*scriptrt.Script) ([]templateScript, error) {
	var templateScripts []templateScript

	for _, s := range scripts {
		contentsHTML, err := highlight.StarlarkToHTML(s.Contents)
		if err != nil {
			return nil, err
		}

		templateScripts = append(templateScripts, templateScript{
			Name:           s.Name,
			CreatedAt:      s.CreatedAt,
			ID:             s.ID,
			ContentsSHA256: s.ContentsSHA256,
			Contents:       template.HTML(contentsHTML),
			CreatedBy:      s.CreatedBy,
			Tags:           s.Tags,
		})
	}

	return templateScripts, nil
}

func (ss *ScriptServer) workflowAnalysisPageHandler(title, defaultView string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workflowID := r.URL.Query().Get("workflow_id")
		runID := r.URL.Query().Get("run_id")
		view := defaultView
		requestedView := r.URL.Query().Get("view")
		switch requestedView {
		case "timeline", "debugger", "split":
			view = requestedView
		}

		htmlutil.RenderTemplate(r.Context(), templateFS, "templates/script_analysis.html", w, htmlutil.MapPage{
			"Title":             title,
			"ContentLayoutType": "None",
			"WorkflowID":        workflowID,
			"RunID":             runID,
			"DefaultView":       view,
			"GrafanaBasePath":   ss.grafanaBasePath,
		})
	}
}

func (ss *ScriptServer) sendWorkflowCommand(w http.ResponseWriter, r *http.Request) {
	user := router.UserFromRequest(r)

	// Parse form data
	if err := r.ParseMultipartForm(65635); err != nil {
		http.Error(w, fmt.Sprintf("Failed to parse form: %v", err), http.StatusBadRequest)
		return
	}

	formValue := func(key string, queryVals url.Values, out *string) bool {
		value := r.FormValue(key)
		if value == "" && queryVals != nil {
			value = queryVals.Get(key)
		}
		if value == "" {
			ss.logger.Error("key value is required to send workflow command", "user", user, "key", key, "content_type", r.Header.Get("Content-Type"))
			http.Error(w, fmt.Sprintf("%q is required to send workflow command", key), http.StatusBadRequest)
			return false
		}
		*out = value
		return true
	}

	logger := ss.logger

	// there are 3 required parameters, workflow_id, run_id and command.
	// each command may have additional arguments.
	// these can be packed into the command as query params
	// or can be provided as form values (form values win conflicts)
	var rawCommand string
	if !formValue("command", nil, &rawCommand) {
		return
	}

	command, commandArgs := scriptworkflow.ParseScriptWorkflowControlCommand(rawCommand)

	var workflowID, runID string
	if !formValue("workflow_id", commandArgs, &workflowID) {
		return
	}
	// allow run_id to be blank, to signal the current run
	runID = r.FormValue("run_id")
	if runID == "" {
		runID = commandArgs.Get("run_id")
	}

	switch command {
	case scriptworkflow.ScriptWorkflowControlCommandRestartWithLatest:
		var reason string
		if !formValue("reason", commandArgs, &reason) {
			return
		}
		commandArgs.Set("reason", reason)
		logger = logger.With("reason", reason)
		rawCommand = scriptworkflow.MakeScriptWorkflowControlCommand(command, commandArgs)
	}

	if _, ok := ss.describeWorkflowForTenant(w, r, workflowID, runID); !ok {
		return
	}
	if err := temporalutil.ClientFromContext(r.Context()).SignalWorkflow(r.Context(), workflowID, runID, scriptworkflow.ScriptWorkflowControlSignalName, rawCommand); err != nil {
		logger.Error("failed to send workflow command", "error", err, "user", user, "workflow", workflowID, "run", runID, "rawCommand", rawCommand)
		http.Error(w, fmt.Sprintf("Failed to send workflow command: %v", err), http.StatusInternalServerError)
		return
	}
	logger.Info("sent workflow command", "user", user, "workflow", workflowID, "run", runID, "rawCommand", rawCommand)
}

// WorkflowCancelConflict describes the closed run that rejected cancellation.
type WorkflowCancelConflict struct {
	WorkflowStatusResponse
	Error string `json:"error"`
}

// @Summary Cancel Workflow
// @Description Requests cancellation of a running or paused workflow. A successful response acknowledges the request. The workflow may still be running.
// @Tags workflows
// @Accept  multipart/form-data
// @Produce  json
// @Param workflow_id formData string true "Workflow ID"
// @Param run_id formData string false "Run ID (optional, cancels current run if omitted)"
// @Param reason formData string false "Reason for cancellation"
// @Success 200 {object} map[string]string "OK"
// @Failure 400 {object} httpresponse.Body "Bad Request"
// @Failure 404 {object} httpresponse.Body "Not Found"
// @Failure 409 {object} WorkflowCancelConflict "Workflow already closed"
// @Failure 500 {object} httpresponse.Body "Internal Server Error"
// @Router /api/v1/workflow/cancel [post]
func (ss *ScriptServer) cancelWorkflow(w http.ResponseWriter, r *http.Request) error {
	user := router.UserFromRequest(r)

	// Parse form data
	if err := r.ParseMultipartForm(65635); err != nil {
		return &httpresponse.Error{Status: http.StatusBadRequest, Message: "Failed to parse form"}
	}

	workflowID := r.FormValue("workflow_id")
	if workflowID == "" {
		return &httpresponse.Error{Status: http.StatusBadRequest, Message: "workflow_id is required"}
	}

	runID := r.FormValue("run_id")
	reason := r.FormValue("reason")
	if reason == "" {
		reason = "workflow cancelled via API"
	}

	info, err := resolveWorkflowRun(r.Context(), workflowID, runID)
	if err != nil {
		return err
	}
	resolvedRunID := info.GetExecution().GetRunId()
	// Temporal accepts cancellation of a closed run as a no-op.
	switch info.Status {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_PAUSED:
	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, enums.WORKFLOW_EXECUTION_STATUS_FAILED,
		enums.WORKFLOW_EXECUTION_STATUS_CANCELED, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		message := fmt.Sprintf("cannot cancel workflow with status %s", info.Status)
		if !httpresponse.Accepts(r, "application/json") {
			return &httpresponse.Error{Status: http.StatusConflict, Message: message}
		}
		w.Header().Add("Vary", "Accept")
		return httpresponse.WriteJSON(w, http.StatusConflict, WorkflowCancelConflict{
			WorkflowStatusResponse: WorkflowStatusResponse{
				WorkflowID: workflowID,
				RunID:      resolvedRunID,
				Status:     enums.WorkflowExecutionStatus_name[int32(info.Status)],
			},
			Error: message,
		})
	default:
		return &httpresponse.Error{Status: http.StatusInternalServerError, Message: "unknown workflow execution status"}
	}

	attrs := []any{"user", user, "workflow", workflowID, "run", resolvedRunID, "reason", reason}
	if err := temporalutil.ClientFromContext(r.Context()).CancelWorkflow(r.Context(), workflowID, resolvedRunID); err != nil {
		return &httpresponse.Error{
			Status: http.StatusInternalServerError, Message: "Failed to cancel workflow",
			Cause: err, LogMessage: "failed to cancel workflow", LogAttrs: attrs,
		}
	}

	ss.logger.InfoContext(r.Context(), "requested workflow cancellation", attrs...)
	return httpresponse.WriteJSON(w, http.StatusOK, map[string]string{
		"status":      "cancelled",
		"workflow_id": workflowID,
		"run_id":      resolvedRunID,
		"reason":      reason,
	})
}

type StartBulkRestartWorkflowRequest struct {
	Workflows []WorkflowIdentifier `json:"workflows"`
	Reason    string               `json:"reason"`
	UserEmail string               `json:"user_email"`
}

type StartBulkRestartWorkflowResponse struct {
	WorkflowID     string `json:"workflow_id"`
	RunID          string `json:"run_id"`
	Message        string `json:"message"`
	TemporalUILink string `json:"temporal_ui_link,omitempty"`
}

type bulkOperationType string

const (
	bulkOpRestart   bulkOperationType = "restart"
	bulkOpCancel    bulkOperationType = "cancel"
	bulkOpTerminate bulkOperationType = "terminate"
)

type bulkOperationConfig struct {
	workflowName string
	workflowArgs func(StartBulkRestartWorkflowRequest) interface{}
	resultType   func() interface{}
}

var bulkOperationConfigs = map[bulkOperationType]bulkOperationConfig{
	bulkOpRestart: {
		workflowName: BulkRestartWorkflowName,
		workflowArgs: func(req StartBulkRestartWorkflowRequest) interface{} { return BulkRestartWorkflowArgs(req) },
		resultType:   func() interface{} { return &BulkRestartWorkflowResult{} },
	},
	bulkOpCancel: {
		workflowName: BulkCancelWorkflowName,
		workflowArgs: func(req StartBulkRestartWorkflowRequest) interface{} { return BulkCancelWorkflowArgs(req) },
		resultType:   func() interface{} { return &BulkCancelWorkflowResult{} },
	},
	bulkOpTerminate: {
		workflowName: BulkTerminateWorkflowName,
		workflowArgs: func(req StartBulkRestartWorkflowRequest) interface{} { return BulkTerminateWorkflowArgs(req) },
		resultType:   func() interface{} { return &BulkTerminateWorkflowResult{} },
	},
}

func (ss *ScriptServer) startBulkOperationWorkflow(w http.ResponseWriter, r *http.Request, opType bulkOperationType) {
	config, ok := bulkOperationConfigs[opType]
	if !ok {
		http.Error(w, fmt.Sprintf("Unknown operation type: %s", opType), http.StatusInternalServerError)
		return
	}

	ctx := r.Context()
	user := router.UserFromRequest(r)

	var req StartBulkRestartWorkflowRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("Invalid JSON: %v", err), http.StatusBadRequest)
		return
	}

	// Audit attribution must come from the authenticated identity.
	req.UserEmail = user

	if len(req.Workflows) == 0 {
		http.Error(w, "No workflows specified", http.StatusBadRequest)
		return
	}

	if req.Reason == "" {
		http.Error(w, fmt.Sprintf("%s reason is required", opType), http.StatusBadRequest)
		return
	}
	for _, target := range req.Workflows {
		if target.WorkflowID == "" {
			continue
		}
		_, err := core.DescribeWorkflowForTenant(ctx, temporalutil.ClientFromContext(ctx), target.WorkflowID, target.RunID)
		if errors.Is(err, core.ErrWorkflowNotInTenant) {
			http.Error(w, "workflow not found", http.StatusNotFound)
			return
		}
		if err != nil {
			ss.logger.Warn("Unable to verify bulk workflow target ownership", "operation", opType, "workflow_id", target.WorkflowID, "run_id", target.RunID, "error", err)
			if !core.IsUnresolvedWorkflowTarget(err) {
				http.Error(w, fmt.Sprintf("Failed to describe workflow: %v", err), http.StatusInternalServerError)
				return
			}
		}
	}

	workflowID := fmt.Sprintf("bulk-%s-%d", opType, time.Now().UnixNano())
	workflowOptions := client.StartWorkflowOptions{
		TaskQueue: ss.m.Worker.TaskQueue(),
	}

	execution, err := ss.m.TenantWorkflowExecutor.Execute(ctx, temporalutil.ClientFromContext(ctx), workflowexec.TenantStartRequest{
		ID:      workflowexec.LogicalID(workflowID),
		Options: workflowOptions,
	}, config.workflowName, config.workflowArgs(req))
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to start bulk %s workflow: %v", opType, err), http.StatusInternalServerError)
		return
	}

	temporalLink := ""
	if temporalUIBaseURL := htmlutil.AuthorizedTemporalUIBaseURL(r.Context()); temporalUIBaseURL != "" {
		temporalLink = fmt.Sprintf("%sworkflows/%s/%s/history", temporalUIBaseURL, execution.GetID(), execution.GetRunID())
	}

	response := StartBulkRestartWorkflowResponse{
		WorkflowID:     execution.GetID(),
		RunID:          execution.GetRunID(),
		Message:        fmt.Sprintf("Bulk %s workflow started. Query progress at /api/v1/script/bulk_%s_workflow/%s", opType, opType, execution.GetID()),
		TemporalUILink: temporalLink,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (ss *ScriptServer) queryBulkOperationWorkflow(w http.ResponseWriter, r *http.Request, opType bulkOperationType) {
	config, ok := bulkOperationConfigs[opType]
	if !ok {
		http.Error(w, fmt.Sprintf("Unknown operation type: %s", opType), http.StatusInternalServerError)
		return
	}

	ctx := r.Context()
	workflowID := r.PathValue("workflow_id")
	if workflowID == "" {
		http.Error(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	if _, ok := ss.describeWorkflowForTenant(w, r, workflowID, ""); !ok {
		return
	}
	resp, err := temporalutil.ClientFromContext(ctx).QueryWorkflow(ctx, workflowID, "", "get_progress")
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to query workflow: %v", err), http.StatusInternalServerError)
		return
	}

	result := config.resultType()
	if err := resp.Get(result); err != nil {
		http.Error(w, fmt.Sprintf("Failed to decode query result: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (ss *ScriptServer) startBulkRestartWorkflow(w http.ResponseWriter, r *http.Request) {
	ss.startBulkOperationWorkflow(w, r, bulkOpRestart)
}

func (ss *ScriptServer) queryBulkRestartWorkflow(w http.ResponseWriter, r *http.Request) {
	ss.queryBulkOperationWorkflow(w, r, bulkOpRestart)
}

func (ss *ScriptServer) startBulkCancelWorkflow(w http.ResponseWriter, r *http.Request) {
	ss.startBulkOperationWorkflow(w, r, bulkOpCancel)
}

func (ss *ScriptServer) queryBulkCancelWorkflow(w http.ResponseWriter, r *http.Request) {
	ss.queryBulkOperationWorkflow(w, r, bulkOpCancel)
}

func (ss *ScriptServer) startBulkTerminateWorkflow(w http.ResponseWriter, r *http.Request) {
	ss.startBulkOperationWorkflow(w, r, bulkOpTerminate)
}

func (ss *ScriptServer) queryBulkTerminateWorkflow(w http.ResponseWriter, r *http.Request) {
	ss.queryBulkOperationWorkflow(w, r, bulkOpTerminate)
}

// @Summary Update Script Tags
// @Description Updates the tags for a script
// @Tags scripts
// @Param id path string true "Script ID"
// @Param tags formData []string true "Tags"
// @Success 200 {string} string "OK"
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/script/{id}/update-tags [post]
func (ss *ScriptServer) updateScriptTags(w http.ResponseWriter, r *http.Request) {
	scriptIDStr := r.PathValue("id")
	if scriptIDStr == "" {
		http.Error(w, "must provide script ID", http.StatusBadRequest)
		return
	}

	scriptID, err := uuid.Parse(scriptIDStr)
	if err != nil {
		http.Error(w, "invalid script ID", http.StatusBadRequest)
		return
	}

	rawTags := strings.Split(r.FormValue("tags"), ",")
	var filteredTags []string
	for _, tag := range rawTags {
		tag = strings.TrimSpace(tag)
		if tag != "" {
			filteredTags = append(filteredTags, tag)
		}
	}

	script, err := ss.m.Store.GetScript(r.Context(), scriptID)
	if err != nil {
		http.Error(w, "failed to get script: "+err.Error(), http.StatusInternalServerError)
		return
	}

	err = ss.m.Store.UpdateScriptTags(r.Context(), scriptID, filteredTags)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Redirect back to origin
	origin := r.Header.Get("Referer")
	if origin == "" {
		origin = fmt.Sprintf("/script/%s/%s", url.PathEscape(script.Name), scriptID)
	}
	http.Redirect(w, r, origin, http.StatusSeeOther)
}
