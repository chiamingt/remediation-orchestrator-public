// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflownames"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	diagnosticMode                      = "diagnostic"
	remediationMode                     = "remediation"
	remediationPolicyVersionKey         = "agent-remediation-policy"
	ModuleName                          = workflownames.AgentModule
	AgentWorkflowName                   = workflownames.AgentWorkflow
	agentExecuteTimeoutResultVersionKey = "agent-execute-timeout-result"
)

// Tool type constants
const (
	ToolTypeFunction   = "function"
	ToolTypeExpression = "expression"
)

// ChoiceResult represents the result of a choose() function call
type ChoiceResult struct {
	Choice      string `json:"choice"`
	Description string `json:"description"`
}

// Implement starlark.Value interface for ChoiceResult
func (cr *ChoiceResult) String() string {
	return fmt.Sprintf("ChoiceResult(choice=%q, description=%q)", cr.Choice, cr.Description)
}

func (cr *ChoiceResult) Type() string {
	return "ChoiceResult"
}

func (cr *ChoiceResult) Freeze() {}

func (cr *ChoiceResult) Truth() starlark.Bool {
	return starlark.True
}

func (cr *ChoiceResult) Hash() (uint32, error) {
	return 0, fmt.Errorf("unhashable type: ChoiceResult")
}

// Implement starlark.HasAttrs for ChoiceResult
func (cr *ChoiceResult) Attr(name string) (starlark.Value, error) {
	switch name {
	case "choice":
		return starlark.String(cr.Choice), nil
	case "description":
		return starlark.String(cr.Description), nil
	default:
		return nil, nil
	}
}

func (cr *ChoiceResult) AttrNames() []string {
	return []string{"choice", "description"}
}

// RegisteredTool represents a tool that can be invoked by the agent
type RegisteredTool struct {
	Precondition     string              `json:"precondition,omitempty"`
	ApprovalTarget   string              `json:"approval_target,omitempty"`
	ReadOnly         bool                `json:"read_only,omitempty"`
	Name             string              `json:"name"`
	Docstring        string              `json:"docstring"`
	ApprovalRequired bool                `json:"approval_required"`
	Source           string              `json:"source"`
	SourceHash       string              `json:"source_hash"`
	RequiredParams   map[string][]string `json:"required_params"`
	ToolType         string              `json:"tool_type"` // "function" or "expression"
	// Expression tool fields
	ModuleName   string `json:"module_name,omitempty"`
	FunctionName string `json:"function_name,omitempty"`
}

// ToolDefinition represents a tool to be registered inline with execute
type ToolDefinition struct {
	precondition        string
	readOnly            bool
	approvalTargetParam [2]string
	remediation         bool
	Name                string `json:"name"`
	Source              string `json:"source"`
	ApprovalRequired    bool   `json:"approval_required"`
}

type AgentWorkflowArgs struct {
	RemediationGrant map[string]string                            `json:"remediation_grant,omitempty"`
	ExecutionMode    string                                       `json:"execution_mode,omitempty"`
	InitialPrompt    string                                       `json:"initial_prompt"`
	Choices          map[string]string                            `json:"choices"`
	Tools            []RegisteredTool                             `json:"tools"`       // All tools (inline + registry), pre-built and validated
	ToolParams       map[string]map[string]*scriptrt.DurableValue `json:"tool_params"` // Parameters for tools
	Label            string                                       `json:"label"`       // Label to identify this agent (default: "default")
	DebugMetadata    map[string]interface{}                       `json:"debug_metadata,omitempty"`
	// InitialFeatureFlags carries the parent workflow's ambient feature flag
	// snapshot into the agent child workflow.
	InitialFeatureFlags map[string]bool `json:"initial_feature_flags,omitempty"`
	// ReflectGaps / ReflectHandoff request the best-effort post-choice reflection
	// passes. They run after the decision is made and never affect it.
	ReflectGaps    bool `json:"reflect_gaps,omitempty"`
	ReflectHandoff bool `json:"reflect_handoff,omitempty"`
}

type AgentWorkflowResults struct {
	Choice               string       `json:"choice"`
	Description          string       `json:"description"`
	IterationsToChoice   int          `json:"iterations_to_choice,omitempty"`
	TotalErrors          int          `json:"total_errors,omitempty"`
	MaxIterationsReached bool         `json:"max_iterations_reached,omitempty"`
	TokensInput          int64        `json:"tokens_input,omitempty"`
	TokensOutput         int64        `json:"tokens_output,omitempty"`
	Model                string       `json:"model,omitempty"`
	EffortLevel          string       `json:"effort_level,omitempty"`
	AgentLabel           string       `json:"agent_label,omitempty"`
	ReflectionGaps       *GapReport   `json:"reflection_gaps,omitempty"`
	ReflectionHandoff    *HandoffPlan `json:"reflection_handoff,omitempty"`
}

func (r *AgentWorkflowResults) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"choice":                 scriptrt.MakeStarValue("The choice made by the agent.", r.Choice),
		"description":            scriptrt.MakeStarValue("The description of the agent's decision.", r.Description),
		"iterations_to_choice":   scriptrt.MakeStarValue("Number of iterations taken to reach the choice.", r.IterationsToChoice),
		"total_errors":           scriptrt.MakeStarValue("Total number of errors encountered during execution.", r.TotalErrors),
		"max_iterations_reached": scriptrt.MakeStarValue("Whether the agent reached the maximum iteration limit.", r.MaxIterationsReached),
		"tokens_input":           scriptrt.MakeStarValue("Total LLM input (prompt) tokens summed across all agent iterations.", r.TokensInput),
		"tokens_output":          scriptrt.MakeStarValue("Total LLM output (completion) tokens summed across all agent iterations.", r.TokensOutput),
		"model":                  scriptrt.MakeStarValue("LLM model used for the last iteration (may differ from config default if the capability ladder swapped).", r.Model),
		"effort_level":           scriptrt.MakeStarValue("Resolved reasoning_effort used for the last iteration.", r.EffortLevel),
		"agent_label":            scriptrt.MakeStarValue("Label identifying this agent invocation, mirrors the label= kwarg passed to agent.execute().", r.AgentLabel),
		"reflection_gaps":        scriptrt.MakeStarValue("Capability gaps the agent reported after choosing; present only when reflect_gaps was set and the agent reported something, otherwise None.", toStarData(r.ReflectionGaps)),
		"reflection_handoff":     scriptrt.MakeStarValue("Suggested next steps for a human (advisory, never executed); present only when reflect_handoff was set and the agent had a useful suggestion, otherwise None.", toStarData(r.ReflectionHandoff)),
	}
}

// Module is the main struct for the agent module
type Module struct {
	llm                    *llm.Module
	runtime                *scriptrt.Runtime
	logger                 *slog.Logger
	config                 ModuleConfig
	worker                 worker.Worker
	store                  store.Store
	metrics                *metrics.Module
	indexStore             *AgentIndexStore
	temporalUIBaseURL      string
	generateCode           temporalutil.ExecuteActivityFunc[generateCodeArgs, generateCodeResult]
	getAllFeatureFlags     temporalutil.ExecuteActivityFunc[getAllFeatureFlagsArgs, getAllFeatureFlagsResult]
	indexRun               temporalutil.ExecuteActivityFunc[indexRunArgs, struct{}]
	indexMessage           temporalutil.ExecuteActivityFunc[indexMessageArgs, struct{}]
	indexToolCall          temporalutil.ExecuteActivityFunc[indexToolCallArgs, struct{}]
	indexStateUpdate       temporalutil.ExecuteActivityFunc[indexStateUpdateArgs, struct{}]
	indexComplete          temporalutil.ExecuteActivityFunc[indexCompleteArgs, struct{}]
	indexReflections       temporalutil.ExecuteActivityFunc[indexReflectionsArgs, struct{}]
	hydratePage            temporalutil.ExecuteActivityFunc[hydratePageArgs, hydratePageResult]
	reconcileStale         temporalutil.ExecuteActivityFunc[reconcileStaleArgs, reconcileStaleResult]
	tenantWorkflowExecutor *workflowexec.TenantExecutor
	agentWorkflowName      string
	functionHooks          []scriptrt.FunctionHook
}

// ModuleOption supplies construction-only module dependencies.
type ModuleOption func(*Module)

// WithFunctionHooksForTest runs hooks on the function calls agent tool code
// makes. Production loaders do not supply this option.
func WithFunctionHooksForTest(hooks ...scriptrt.FunctionHook) ModuleOption {
	return func(m *Module) {
		m.functionHooks = append(m.functionHooks, hooks...)
	}
}

type generateCodeArgs struct {
	Messages   []llm.Message `json:"messages"`
	Capability string        `json:"capability,omitempty"`
	Model      string        `json:"model,omitempty"`
}

type generateCodeResult struct {
	StarlarkCode       string  `json:"starlark_code"`
	Reasoning          string  `json:"reasoning"`
	LLMModel           string  `json:"llm_model,omitempty"`
	LLMReasoningEffort string  `json:"llm_reasoning_effort,omitempty"`
	LLMRetries         int     `json:"llm_retries,omitempty"`
	LLMFallbacks       int     `json:"llm_fallbacks,omitempty"`
	LLMElapsed         float64 `json:"llm_elapsed_seconds,omitempty"`
	LLMInputTokens     int     `json:"llm_input_tokens,omitempty"`
	LLMOutputTokens    int     `json:"llm_output_tokens,omitempty"`
}

// hostnameFromParentSearchAttribute reads the "Hostname" keyword search
// attribute from the parent workflow execution. Breakfix script workflows set
// Hostname when they start; child agent workflows do not
// inherit it, so we resolve it from the parent at index time. Unexpected
// failures (Temporal API error, undecodable payload) are logged at WARN and
// nil is returned so the agent run still indexes with hostname=NULL; the
// missing-attribute and empty-string paths are expected (agents without a
// breakfix parent) and stay silent.
func hostnameFromParentSearchAttribute(ctx context.Context, c client.Client, logger *slog.Logger, parentWorkflowID, parentRunID *string) *string {
	if parentWorkflowID == nil || *parentWorkflowID == "" {
		return nil
	}
	runID := ""
	if parentRunID != nil {
		runID = *parentRunID
	}
	desc, err := c.DescribeWorkflowExecution(ctx, *parentWorkflowID, runID)
	if err != nil {
		logger.WarnContext(ctx, "failed to describe parent workflow for hostname",
			"parent_workflow_id", *parentWorkflowID, "parent_run_id", runID, "error", err)
		return nil
	}
	attrs := desc.GetWorkflowExecutionInfo().GetSearchAttributes()
	if attrs == nil {
		return nil
	}
	payload, ok := attrs.GetIndexedFields()["Hostname"]
	if !ok {
		return nil
	}
	var hostname string
	if err := converter.GetDefaultDataConverter().FromPayload(payload, &hostname); err != nil {
		logger.WarnContext(ctx, "failed to decode Hostname search attribute payload",
			"parent_workflow_id", *parentWorkflowID, "parent_run_id", runID, "error", err)
		return nil
	}
	if hostname == "" {
		return nil
	}
	return &hostname
}

type (
	getAllFeatureFlagsArgs   struct{}
	getAllFeatureFlagsResult struct {
		Flags map[string]bool `json:"flags"`
	}
)

// Activity payloads for self-indexing
type indexRunArgs struct {
	WorkflowID       string            `json:"workflow_id"`
	RunID            string            `json:"run_id"`
	ParentWorkflowID *string           `json:"parent_workflow_id,omitempty"`
	ParentRunID      *string           `json:"parent_run_id,omitempty"`
	AgentLabel       string            `json:"agent_label"`
	InitialPrompt    string            `json:"initial_prompt"`
	Choices          map[string]string `json:"choices"`
	Tools            []ToolInfo        `json:"tools"`
	DebugMetadata    json.RawMessage   `json:"debug_metadata,omitempty"`
	TimeoutSeconds   *int64            `json:"timeout_seconds,omitempty"`
	MaxIterations    *int              `json:"max_iterations,omitempty"`
	RequireApproval  *bool             `json:"require_approval,omitempty"`
	StartedAt        time.Time         `json:"started_at"`
}

type indexMessageArgs struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	SequenceID int    `json:"sequence_id"`
	Iteration  int    `json:"iteration"`
	Role       string `json:"role"`
	Content    string `json:"content"`
}

type indexToolCallArgs struct {
	WorkflowID string  `json:"workflow_id"`
	RunID      string  `json:"run_id"`
	SequenceID int     `json:"sequence_id"`
	Iteration  int     `json:"iteration"`
	ToolName   string  `json:"tool_name"`
	ToolInput  *string `json:"tool_input,omitempty"`
	ToolOutput *string `json:"tool_output,omitempty"`
	Error      *string `json:"error,omitempty"`
	DurationMs *int    `json:"duration_ms,omitempty"`
}

type indexStateUpdateArgs struct {
	WorkflowID         string  `json:"workflow_id"`
	RunID              string  `json:"run_id"`
	Iteration          int     `json:"iteration"`
	WaitingForApproval bool    `json:"waiting_for_approval"`
	LastError          *string `json:"last_error,omitempty"`
}

type indexCompleteArgs struct {
	WorkflowID       string    `json:"workflow_id"`
	RunID            string    `json:"run_id"`
	Status           string    `json:"status"`
	CompletedAt      time.Time `json:"completed_at"`
	ElapsedSeconds   *int64    `json:"elapsed_seconds,omitempty"`
	FinalChoice      *string   `json:"final_choice,omitempty"`
	FinalDescription *string   `json:"final_description,omitempty"`
	TotalErrors      *int      `json:"total_errors,omitempty"`
}

type indexReflectionsArgs struct {
	WorkflowID  string          `json:"workflow_id"`
	RunID       string          `json:"run_id"`
	Reflections []ReflectionRow `json:"reflections"`
}

// ToolInfo is a compact representation of a tool for indexing.
type ToolInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

func NewModule(
	config ModuleConfig,
	llm *llm.Module,
	runtime *scriptrt.Runtime,
	logger *slog.Logger,
	w worker.Worker,
	metricsModule *metrics.Module,
	dbPool *pgxpool.Pool,
	store store.Store,
	temporalUIBaseURL string,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	agentWorkflowName string,
	opts ...ModuleOption,
) (*Module, error) {
	config = config.WithDefaults()

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	if tenantWorkflowExecutor == nil {
		return nil, fmt.Errorf("tenant workflow executor is required")
	}

	m := &Module{
		llm:                    llm,
		runtime:                runtime,
		logger:                 logger,
		config:                 config,
		worker:                 w,
		store:                  store,
		metrics:                metricsModule,
		indexStore:             NewAgentIndexStore(dbPool),
		temporalUIBaseURL:      temporalUIBaseURL,
		tenantWorkflowExecutor: tenantWorkflowExecutor,
		agentWorkflowName:      agentWorkflowName,
	}
	for _, opt := range opts {
		opt(m)
	}

	agentRetryPolicy := agentActivityRetryPolicy()
	m.registerGenerateCodeActivity(w)
	m.getAllFeatureFlags = temporalutil.RegisterActivity(w, "agent", "get_all_feature_flags", m.getAllFeatureFlagsActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.indexRun = temporalutil.RegisterActivity(w, ModuleName, "index_run", m.indexRunActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.indexMessage = temporalutil.RegisterActivity(w, ModuleName, "index_message", m.indexMessageActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.indexToolCall = temporalutil.RegisterActivity(w, ModuleName, "index_tool_call", m.indexToolCallActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.indexStateUpdate = temporalutil.RegisterActivity(w, ModuleName, "index_state_update", m.indexStateUpdateActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.indexComplete = temporalutil.RegisterActivity(w, ModuleName, "index_complete", m.indexCompleteActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.indexReflections = temporalutil.RegisterActivity(w, ModuleName, "index_reflections", m.indexReflectionsActivity, temporalutil.DefaultFastTimeout, agentRetryPolicy)
	m.hydratePage = temporalutil.RegisterActivity(w, ModuleName, "hydrate_page", m.hydratePageActivity, temporalutil.DefaultSlowTimeout, agentRetryPolicy)
	m.reconcileStale = temporalutil.RegisterActivity(w, ModuleName, "reconcile_stale", m.reconcileStaleActivity, temporalutil.DefaultSlowTimeout, agentRetryPolicy)

	w.RegisterWorkflow(AgentWorkflowName, m.AgentWorkflow)
	w.RegisterWorkflow(HydrateAgentsWorkflowName, m.HydrateAgentsWorkflow)
	w.RegisterWorkflow(ReconcileAgentsWorkflowName, m.ReconcileAgentsWorkflow)

	// Define metrics for the agent module
	defineMetrics(m)

	return m, nil
}

func agentActivityRetryPolicy() temporalutil.ActivityOption {
	return temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		InitialInterval:    5 * time.Second,
		BackoffCoefficient: 2.0,
		MaximumInterval:    15 * time.Minute,
		MaximumAttempts:    10,
	})
}

func (mod *Module) registerGenerateCodeActivity(w worker.Worker) {
	mod.generateCode = temporalutil.RegisterActivity(w, ModuleName, "generate_code", mod.generateCodeActivity,
		temporalutil.Timeout{StartToClose: 5 * time.Minute, ScheduleToClose: 30 * time.Minute}, agentActivityRetryPolicy())
}

func (mod *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	return []client.ScheduleOptions{{
		ID: "agent-reconcile",
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: 10 * time.Minute}},
			Jitter:    time.Minute,
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        "agent-reconcile-run",
			Workflow:  ReconcileAgentsWorkflowName,
			TaskQueue: taskQueue,
			Args:      []any{ReconcileAgentsArgs{}},
		},
	}}
}

func (mod *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	mux.HandleFunc("GET /system/agents", rbac.ScopeWorkflowView, mod.getAgentsHandler)
	mux.HandleFunc("GET /dashboards/agents", rbac.ScopeWorkflowView, mod.getDashboardHandler)
	mux.HandleFunc("GET /dashboards/agents/duration_stats", rbac.ScopeWorkflowView, mod.getDurationStatsHandler)
	mux.HandleFunc("GET /dashboards/agents/choice_stats", rbac.ScopeWorkflowView, mod.getChoiceStatsHandler)
	mux.HandleFunc("GET /dashboards/agents/choice_over_time_stats", rbac.ScopeWorkflowView, mod.getChoiceOverTimeStatsHandler)
	mux.HandleFunc("GET /system/agents/{workflowID}", rbac.ScopeWorkflowView, mod.getAgentDetailHandler)
	mux.HandleFunc("POST /system/agents/{workflowID}/approve", rbac.ScopeWorkflowAdmin, mod.sendApprovalHandler)
}

// MaterializedViewManagerConfigs returns the materialized view configurations for this module.
// These are registered with a core.MaterializedViewManager during module loading.
// All views have unique indexes, enabling concurrent refresh after their initial populate.
func (mod *Module) MaterializedViewManagerConfigs() []core.MaterializedViewManagerConfig {
	return []core.MaterializedViewManagerConfig{
		{
			Name:            "agent_tool_path_stats",
			RefreshInterval: 10 * time.Minute,
			HasUniqueIndex:  true,
		},
		{
			Name:            "agent_run_duration_stats_hourly",
			RefreshInterval: 10 * time.Minute,
			HasUniqueIndex:  true,
		},
		{
			Name:            "agent_run_duration_stats_overall",
			RefreshInterval: 10 * time.Minute,
			HasUniqueIndex:  true,
		},
		{
			Name:            "agent_choice_stats_hourly",
			RefreshInterval: 10 * time.Minute,
			HasUniqueIndex:  true,
		},
	}
}

func (mod *Module) Doc() string {
	return "This module provides Agentic breakfix capabilities."
}

func (mod *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("The result of an agent workflow execution.", &AgentWorkflowResults{}),
	}
}

func (mod *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"execute": scriptrt.MakeStarFn(
			"run an ai agent with tools from registry or inline definitions",
			[]scriptrt.Param{
				{Name: "prompt", Doc: "The prompt describing what are you fixing/doing?"},
				{Name: "choices", Doc: "The choices the agent can make before returning"},
				{Name: "tools", Doc: "List of tools: [func1, func2] or [{tool: name, source: expr, approval_required: bool, read_only: bool}, ...]. Functions use default options. Dicts specify source (inline) or omit for registry. In remediation mode, approval_target_param=[module, key] identifies the non-sensitive string parameter to display for review. Declare it for composite actions and actions that use parent parameters. A consequential tool may name a reviewed boolean read-only function as its precondition; a blocked check preserves the grant."},
				{Name: "tool_params", Doc: "Parameters available to tools via param() function"},
				{Name: "label", Doc: "Label to identify this agent in the index", Optional: true, Default: "default"},
				{Name: "debug_metadata", Doc: "Arbitrary key-value data stored alongside the agent run for later analysis", Optional: true, Default: map[string]interface{}(nil)},
				{Name: "reflect_gaps", Doc: "If true, after the agent chooses, run a best-effort reflection pass that returns capability gaps (missing tools/commands/output enrichment) on result.reflection_gaps for the platform. Off by default. Adds an LLM call; never affects the decision.", Optional: true, Default: false},
				{Name: "reflect_handoff", Doc: "If true, after the agent chooses, run a best-effort reflection pass that returns suggested next-step commands for a human on result.reflection_handoff (advisory only, never executed). Off by default.", Optional: true, Default: false},
				{Name: "execution_mode", Doc: "Use diagnostic for reviewed read_only tools or remediation for call-bound authorization. Both honor explicit tool approvals. Upgrade all workers handling the run before opting in. Omit for existing tool behavior.", Optional: true, Default: ""},
				{Name: "remediation_grant", Doc: "Map one registered tool name to the exact module call authorized for one attempt, e.g. {\"update_item\": 'sample.update(\"item\", state=\"ready\")'}. Use scalar literals in the grant. The registered call can also use string, integer, or boolean param() values from the parent. The tool may be a single-call wrapper. Perform safety checks before proposing the action. Explicit approval still applies.", Optional: true, Default: map[string]string(nil)},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The choice the agent made"},
			},
			func(ctx workflow.Context, prompt string, choices map[string]string, tools []interface{}, toolParams map[string]map[string]any, label string, debugMetadata map[string]interface{}, reflectGaps bool, reflectHandoff bool, executionMode string, remediationGrant map[string]string) (*AgentWorkflowResults, error) {
				timeoutResultVersion := workflow.GetVersion(ctx, agentExecuteTimeoutResultVersionKey, workflow.DefaultVersion, 1)
				if label == "" {
					label = "default"
				}
				workflow.GetLogger(ctx).Info("agent.execute: starting agent workflow", "label", label)

				tls, _ := scriptrt.GetThreadLocalStorageFromContext(ctx)

				var parentScript *scriptrt.Script
				if s != nil {
					parentScript = s.GetScript()
				}

				var loadedScripts []*scriptrt.Script
				if s != nil {
					// Includes the full transitive dependency closure (pinned at workflow start).
					loadedScripts = s.DependencyScriptsList()
				}

				if len(remediationGrant) > 0 && executionMode != remediationMode {
					return &AgentWorkflowResults{Choice: "ERROR", Description: "a remediation grant requires remediation mode", TotalErrors: 1}, nil
				}
				if !supportsExecutionMode(ctx, executionMode) {
					return &AgentWorkflowResults{Choice: "ERROR", Description: fmt.Sprintf("unknown agent execution mode %q", executionMode), TotalErrors: 1}, nil
				}
				if executionMode == diagnosticMode {
					var err error
					tools, err = diagnosticToolDefinitions(tools)
					if err != nil {
						return &AgentWorkflowResults{Choice: "ERROR", Description: err.Error(), TotalErrors: 1}, nil
					}
				}
				allTools, err := buildAndValidateAllTools(tls, parentScript, loadedScripts, tools, toolParams, executionMode == remediationMode)
				if err != nil {
					return &AgentWorkflowResults{
						Choice:               "ERROR",
						Description:          fmt.Sprintf("Failed to build/validate tools: %v", err),
						IterationsToChoice:   0,
						TotalErrors:          1,
						MaxIterationsReached: false,
					}, nil
				}

				if executionMode == diagnosticMode {
					for i := range allTools {
						allTools[i].ReadOnly = true
					}
				}
				wrappedParams := wrapIntoDurableValues(toolParams)

				workflowTimeout := mod.config.GetWorkflowTimeout(ctx)

				future, err := mod.tenantWorkflowExecutor.ExecuteChild(
					ctx,
					workflowexec.TenantChildRequest{
						ID: workflowexec.AutoID(),
						Options: workflow.ChildWorkflowOptions{
							WorkflowExecutionTimeout: workflowTimeout,
						},
					},
					mod.agentWorkflowName,
					AgentWorkflowArgs{
						ExecutionMode:       executionMode,
						RemediationGrant:    remediationGrant,
						InitialPrompt:       prompt,
						Choices:             choices,
						Tools:               allTools,
						ToolParams:          wrappedParams,
						Label:               label,
						DebugMetadata:       debugMetadata,
						InitialFeatureFlags: scriptworkflow.GetAllAmbientFeatureFlags(ctx),
						ReflectGaps:         reflectGaps,
						ReflectHandoff:      reflectHandoff,
					},
				)

				var res AgentWorkflowResults
				if err == nil {
					err = future.Get(ctx, &res)
				}
				if err != nil {
					if mod.metrics != nil {
						mod.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
							CounterName:    MetricAgentExternalFailuresTotal,
							IncrementValue: 1,
						})
					}

					choice := "ERROR"
					var childErr *temporal.ChildWorkflowExecutionError
					if timeoutResultVersion >= 1 && errors.As(err, &childErr) {
						// Activity timeouts retain an ActivityError wrapper and must not become execution timeouts.
						if timeoutErr, ok := childErr.Unwrap().(*temporal.TimeoutError); ok && timeoutErr.TimeoutType() == enumspb.TIMEOUT_TYPE_START_TO_CLOSE {
							choice = "TIMEOUT"
						}
					}

					return &AgentWorkflowResults{
						Choice:               choice,
						Description:          fmt.Sprintf("Agent workflow execution failed: %v", err),
						IterationsToChoice:   0,
						TotalErrors:          1,
						MaxIterationsReached: false,
					}, nil
				}

				return &res, nil
			},
		),
		"generate_starlark": scriptrt.MakeStarFn(
			"Generate Starlark code using LLM based on a prompt",
			[]scriptrt.Param{
				{Name: "prompt", Doc: "The prompt describing what Starlark code to generate"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The generated Starlark code and metadata"},
			},
			func(wctx workflow.Context, prompt string) (map[string]interface{}, error) {
				result, err := mod.generateCode(wctx, generateCodeArgs{
					Messages: []llm.Message{
						{Role: "user", Content: prompt},
					},
					Capability: mod.config.DefaultCapability,
					Model:      mod.config.DefaultModel,
				}).Get(wctx)
				if err != nil {
					return nil, err
				}

				return map[string]interface{}{
					"starlark_code": result.StarlarkCode,
					"reasoning":     result.Reasoning,
				}, nil
			},
		),
	}
}

func wrapIntoDurableValues(toolParams map[string]map[string]any) map[string]map[string]*scriptrt.DurableValue {
	wrappedParams := make(map[string]map[string]*scriptrt.DurableValue)
	for module, params := range wfutil.Iterate(toolParams) {
		wrappedParams[module] = make(map[string]*scriptrt.DurableValue)
		for key, value := range wfutil.Iterate(params) {
			wrappedParams[module][key] = &scriptrt.DurableValue{Value: value}
		}
	}
	return wrappedParams
}

func (mod *Module) getAllFeatureFlagsActivity(ctx context.Context, _ getAllFeatureFlagsArgs) (*getAllFeatureFlagsResult, error) {
	if mod.store == nil {
		return nil, fmt.Errorf("feature flag store is not configured")
	}
	flags, err := mod.store.GetAllFeatureFlags(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get feature flags: %w", err)
	}
	return &getAllFeatureFlagsResult{Flags: flags}, nil
}

func (mod *Module) generateCodeActivity(ctx context.Context, args generateCodeArgs) (*generateCodeResult, error) {
	if mod.llm == nil {
		return nil, fmt.Errorf("llm module is not configured")
	}

	response, err := mod.llm.Chat(ctx, llm.ChatArgs{
		Messages:   args.Messages,
		CallerName: "agent.generateCode",
		Capability: args.Capability,
		Model:      args.Model,
	})
	if err != nil {
		return nil, fmt.Errorf("LLM request failed: %w", err)
	}

	extractedCode := mod.extractCodeFromResponse(response.Response)
	if extractedCode == "" {
		return nil, fmt.Errorf("no starlark code block found in LLM response")
	}

	reasoning := mod.removeCodeBlockFromResponse(response.Response)

	return &generateCodeResult{
		StarlarkCode:       extractedCode,
		Reasoning:          reasoning,
		LLMModel:           response.Model,
		LLMReasoningEffort: response.ReasoningEffort,
		LLMRetries:         response.Retries,
		LLMFallbacks:       response.Fallbacks,
		LLMElapsed:         response.ElapsedSeconds,
		LLMInputTokens:     response.InputTokens,
		LLMOutputTokens:    response.OutputTokens,
	}, nil
}

func (mod *Module) indexRunActivity(ctx context.Context, args indexRunArgs) (*struct{}, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	choicesBytes, err := json.Marshal(args.Choices)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal choices: %w", err)
	}

	toolsBytes, err := json.Marshal(args.Tools)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal tools: %w", err)
	}

	run := AgentRunRow{
		WorkflowID:       args.WorkflowID,
		RunID:            args.RunID,
		ParentWorkflowID: args.ParentWorkflowID,
		ParentRunID:      args.ParentRunID,
		ParentHost:       hostnameFromParentSearchAttribute(ctx, activity.GetClient(ctx), mod.logger, args.ParentWorkflowID, args.ParentRunID),
		AgentLabel:       args.AgentLabel,
		InitialPrompt:    args.InitialPrompt,
		Choices:          choicesBytes,
		Tools:            toolsBytes,
		DebugMetadata:    args.DebugMetadata,
		TimeoutSeconds:   args.TimeoutSeconds,
		MaxIterations:    args.MaxIterations,
		RequireApproval:  args.RequireApproval,
		Status:           "RUNNING",
		StartedAt:        args.StartedAt,
		IndexedByVersion: AgentIndexerVersion,
	}

	if err := mod.indexStore.InsertRun(ctx, run); err != nil {
		return nil, fmt.Errorf("failed to insert agent run: %w", err)
	}
	return &struct{}{}, nil
}

func (mod *Module) indexMessageActivity(ctx context.Context, args indexMessageArgs) (*struct{}, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	if err := mod.indexStore.InsertMessage(ctx, args.WorkflowID, args.RunID, args.SequenceID, args.Iteration, args.Role, args.Content); err != nil {
		return nil, fmt.Errorf("failed to insert message: %w", err)
	}
	return &struct{}{}, nil
}

func (mod *Module) indexToolCallActivity(ctx context.Context, args indexToolCallArgs) (*struct{}, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	if err := mod.indexStore.InsertToolCall(ctx, args.WorkflowID, args.RunID, args.SequenceID, args.Iteration, args.ToolName, args.ToolInput, args.ToolOutput, args.Error, args.DurationMs); err != nil {
		return nil, fmt.Errorf("failed to insert tool call: %w", err)
	}
	return &struct{}{}, nil
}

func (mod *Module) indexStateUpdateActivity(ctx context.Context, args indexStateUpdateArgs) (*struct{}, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	if err := mod.indexStore.UpdateRunState(ctx, args.WorkflowID, args.RunID, args.Iteration, args.WaitingForApproval, args.LastError); err != nil {
		return nil, fmt.Errorf("failed to update run state: %w", err)
	}
	return &struct{}{}, nil
}

func (mod *Module) indexCompleteActivity(ctx context.Context, args indexCompleteArgs) (*struct{}, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	if err := mod.indexStore.UpdateRunCompletion(ctx, args.WorkflowID, args.RunID, args.Status, args.CompletedAt, args.ElapsedSeconds, args.FinalChoice, args.FinalDescription, args.TotalErrors); err != nil {
		return nil, fmt.Errorf("failed to update agent run completion: %w", err)
	}

	return &struct{}{}, nil
}

func (mod *Module) indexReflectionsActivity(ctx context.Context, args indexReflectionsArgs) (*struct{}, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}
	for _, ref := range args.Reflections {
		if len(ref.Payload) == 0 {
			continue
		}
		if err := mod.indexStore.UpsertRunReflection(ctx, args.WorkflowID, args.RunID, ref.Kind, ref.Payload); err != nil {
			return nil, fmt.Errorf("failed to upsert reflection %q: %w", ref.Kind, err)
		}
	}
	return &struct{}{}, nil
}
