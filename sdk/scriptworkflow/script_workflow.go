// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ScriptWorkflowControlSignalName               = "script-workflow-control"
	ScriptWorkflowControlCommandRestartWithLatest = "restart-with-latest"
	ScriptWorkflowControlCommandNop               = "nop"

	ScriptWorkflowDefBlueGreenRoutingWorkflowVersionKey = "script-workflow-def-blue-green-routing"
)

// RuntimeBuilder returns a per-tenant *scriptrt.Runtime for a TOML config
// string. Called from within the workflow after fetching config via activity.
// Injected to avoid import cycles with moduleloader.
type RuntimeBuilder func(configTOML string) (*scriptrt.Runtime, error)

// TenantRuntimeBuilder returns a per-tenant *scriptrt.Runtime for a tenant's
// TOML config. Implementations may cache and reuse the wired runtime per
// (tenantID, configTOML) across runs of the same tenant and config version.
// Injected to avoid import cycles with moduleloader.
type TenantRuntimeBuilder func(tenantID, configTOML string) (*scriptrt.Runtime, error)

// WorkflowRunner holds dependencies needed to run the script workflow logic.
type WorkflowRunner struct {
	Runtime *scriptrt.Runtime

	traceFunctions bool
	hook           scriptrt.FunctionHook
	postCallHook   scriptrt.FunctionReturnHook

	analysisLog *AnalysisLog

	// runtimeBuilder produces a per-tenant runtime when the script workflow
	// runs for a non-default tenant. Used directly for pinned ConfigRef runs
	// (onboarding draft smoke tests) and as the fallback when
	// tenantRuntimeBuilder is nil. The default tenant uses Runtime directly.
	runtimeBuilder RuntimeBuilder
	// tenantRuntimeBuilder, when set, is used for normal active-config runs
	// (zero ConfigRef) so runtimes can be cached per (tenantID, configTOML)
	// without admitting one-shot onboarding drafts into the live cache.
	tenantRuntimeBuilder        TenantRuntimeBuilder
	getDynamicConfigFn          temporalutil.ExecuteActivityFunc[getDynamicConfigArgs, getDynamicConfigResult]
	getScriptFromIDFn           temporalutil.ExecuteActivityFunc[getScriptFromIDArgs, getScriptFromIDResult]
	getLatestScriptFn           temporalutil.ExecuteActivityFunc[getLatestScriptArgs, getLatestScriptResult]
	getAllFeatureFlagsFn        temporalutil.ExecuteActivityFunc[getAllFeatureFlagsFromStoreArgs, getAllFeatureFlagsFromStoreResult]
	printWorkflowLogsUrlFn      temporalutil.ExecuteActivityFunc[printWorkflowLogsUrlArgs, printWorkflowLogsUrlResult]
	selfInsertFn                temporalutil.ExecuteActivityFunc[selfInsertWorkflowRunArgs, selfInsertWorkflowRunResult]
	updateWorkflowRunScriptIDFn temporalutil.ExecuteActivityFunc[updateWorkflowRunScriptIDArgs, updateWorkflowRunScriptIDResult]
	recordFeatureFlagSignalFn   temporalutil.ExecuteActivityFunc[recordFeatureFlagSignalArgs, recordFeatureFlagSignalResult]
	printFn                     temporalutil.ExecuteActivityFunc[printArgs, printResult]
	selectScriptVersionFn       temporalutil.ExecuteActivityFunc[selectScriptVersionArgs, selectScriptVersionResult]
	resolveDependencyScriptsFn  temporalutil.ExecuteActivityFunc[resolveDependencyScriptsArgs, resolveDependencyScriptsResult]
	selfCompleteSkipIndexingFn  temporalutil.ExecuteActivityFunc[selfCompleteSkipIndexingWorkflowRunArgs, selfCompleteSkipIndexingWorkflowRunResult]
}

type WorkflowRunnerOption func(*WorkflowRunner)

// WithFunctionTracing enables observation-only function spans for recorded workflows.
// It is opt-in because exporting a span per function can produce substantial volume.
func WithFunctionTracing() WorkflowRunnerOption {
	return func(wr *WorkflowRunner) { wr.traceFunctions = true }
}

func WithFunctionHooks(hook scriptrt.FunctionHook) WorkflowRunnerOption {
	return func(wr *WorkflowRunner) {
		wr.hook = hook
	}
}

func WithFunctionReturnHooks(hook scriptrt.FunctionReturnHook) WorkflowRunnerOption {
	return func(wr *WorkflowRunner) {
		wr.postCallHook = hook
	}
}

func WithAnalysisLog(analysisLog *AnalysisLog) WorkflowRunnerOption {
	return func(wr *WorkflowRunner) {
		wr.analysisLog = analysisLog
	}
}

func withRuntimeBuilder(runtimeBuilder RuntimeBuilder) WorkflowRunnerOption {
	return func(wr *WorkflowRunner) {
		wr.runtimeBuilder = runtimeBuilder
	}
}

// WithTenantRuntimeBuilder configures a tenant-keyed runtime builder
// (typically backed by a bounded LRU cache) used for normal active-config runs
// (zero ConfigRef). NewWorkflowRunner requires both a non-nil runtimeBuilder
// (used for pinned-ref onboarding draft runs) and a non-nil
// dynamicConfigFetcher alongside it. NewWorkflowRunnerForReplayer rejects this
// option so historical replays stay off the live cache.
func WithTenantRuntimeBuilder(builder TenantRuntimeBuilder) WorkflowRunnerOption {
	return func(wr *WorkflowRunner) {
		wr.tenantRuntimeBuilder = builder
	}
}

func (wr *WorkflowRunner) buildRuntime(tenantID string, ref tenant.ConfigRef, configTOML string) (*scriptrt.Runtime, error) {
	if ref.IsZero() && wr.tenantRuntimeBuilder != nil {
		return wr.tenantRuntimeBuilder(tenantID, configTOML)
	}
	return wr.runtimeBuilder(configTOML)
}

func formatDependencyResolutionSummary(resolutions []scriptrt.DependencyResolution) string {
	parts := make([]string, 0, len(resolutions))
	for _, resolution := range resolutions {
		mode := string(resolution.Resolution)
		if mode == "" {
			mode = "unknown"
		}
		parts = append(parts, fmt.Sprintf("%s -> %s (%s id=%s)", resolution.DependentScriptName, resolution.DependencyName, mode, resolution.DependencyScriptID))
	}
	slices.Sort(parts)
	return "resolved load() dependencies: " + strings.Join(parts, ", ")
}

// NewWorkflowRunner creates and initializes a new WorkflowRunner for production use.
func NewWorkflowRunner(
	rt *scriptrt.Runtime,
	store store.Store,
	workflowLogsBaseURL string,
	worker worker.Worker,
	dynamicConfigFetcher DynamicConfigFetcher,
	runtimeBuilder RuntimeBuilder,
	opts ...WorkflowRunnerOption,
) (*WorkflowRunner, error) {
	wr := &WorkflowRunner{
		Runtime:        rt,
		runtimeBuilder: runtimeBuilder,
	}

	// Apply options
	for _, opt := range opts {
		opt(wr)
	}
	if wr.tenantRuntimeBuilder != nil {
		if wr.runtimeBuilder == nil {
			return nil, fmt.Errorf("WithTenantRuntimeBuilder requires a non-nil runtimeBuilder")
		}
		if dynamicConfigFetcher == nil {
			return nil, fmt.Errorf("WithTenantRuntimeBuilder requires a non-nil dynamicConfigFetcher")
		}
	}

	// Initialize activities
	meter := otel.GetMeterProvider().Meter(
		"maestro-script-workflow",
		metric.WithInstrumentationVersion("1.0.0"),
	)
	featureFlagSignalCounter, err := meter.Int64Counter(
		"maestro_feature_flag_signal_applied_total",
		metric.WithDescription("Count of applied ambient feature flag signals"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create feature flag counter: %w", err)
	}

	swa := &scriptWorkflowActivities{
		store:                    store,
		workflowLogsBaseURL:      workflowLogsBaseURL,
		featureFlagSignalCounter: featureFlagSignalCounter,
		dynamicConfigFetcher:     dynamicConfigFetcher,
	}
	wr.getScriptFromIDFn = temporalutil.RegisterActivity(worker, "scriptserver", getScriptName, swa.getScriptFromID, temporalutil.DefaultFastTimeout)
	wr.getLatestScriptFn = temporalutil.RegisterActivity(worker, "scriptserver", getLatestScriptName, swa.getLatestScript, temporalutil.DefaultFastTimeout)
	wr.selectScriptVersionFn = temporalutil.RegisterActivity(worker, "scriptserver", selectScriptVersion, swa.selectScriptVersion, temporalutil.DefaultFastTimeout)
	wr.getAllFeatureFlagsFn = temporalutil.RegisterActivity(worker, "scriptserver", "get_all_feature_flags", swa.getAllFeatureFlagsFromStore, temporalutil.DefaultFastTimeout)
	wr.printWorkflowLogsUrlFn = temporalutil.RegisterActivity(worker, "scriptserver", "get_workflow_logs_url", swa.printWorkflowLogsUrl, temporalutil.DefaultFastTimeout)
	wr.selfInsertFn = temporalutil.RegisterActivity(worker, "scriptserver", "self_insert_workflow_run", swa.selfInsertWorkflowRun, temporalutil.DefaultFastTimeout)
	wr.updateWorkflowRunScriptIDFn = temporalutil.RegisterActivity(worker, "scriptserver", "update_workflow_run_script_id", swa.updateWorkflowRunScriptID, temporalutil.DefaultFastTimeout)
	wr.recordFeatureFlagSignalFn = temporalutil.RegisterActivity(worker, "scriptserver", "record_feature_flag_signal", swa.recordFeatureFlagSignal, temporalutil.DefaultFastTimeout)
	wr.printFn = temporalutil.RegisterActivity(worker, "scriptserver", "print", swa.print, temporalutil.DefaultFastTimeout)
	wr.resolveDependencyScriptsFn = temporalutil.RegisterActivity(worker, "scriptserver", resolveDependencyScripts, swa.resolveDependencyScripts, temporalutil.DefaultFastTimeout)
	// Only register the dynamic-config activity when a fetcher is configured.
	// The workflow's per-tenant runtime branch is gated on this field being
	// non-nil, so leaving it unset when the static path is in use avoids a
	// no-op activity call in every workflow run.
	if dynamicConfigFetcher != nil {
		wr.getDynamicConfigFn = temporalutil.RegisterActivity(worker, "scriptserver", "get_dynamic_config", swa.getDynamicConfig, temporalutil.DefaultFastTimeout)
	}
	wr.selfCompleteSkipIndexingFn = temporalutil.RegisterActivity(worker, "scriptserver", "self_complete_skip_indexing_workflow_run", swa.selfCompleteSkipIndexingWorkflowRun, temporalutil.DefaultFastTimeout)

	return wr, nil
}

// ResolveRuntime selects the coordinator's tenant runtime and attaches its config
// to the returned context. Configuration is fetched through an activity so it
// is recorded in history; callers must version-gate new calls for replay.
func (wr *WorkflowRunner) ResolveRuntime(ctx workflow.Context, ref tenant.ConfigRef) (workflow.Context, *scriptrt.Runtime, error) {
	if wr.getDynamicConfigFn == nil || wr.runtimeBuilder == nil {
		return ctx, wr.Runtime, nil
	}
	tenantID := tenantcontext.FromWorkflowContext(ctx)
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}
	result, err := wr.getDynamicConfigFn(ctx, getDynamicConfigArgs{TenantID: tenantID, ConfigRef: ref}).Get(ctx)
	if err != nil {
		return ctx, nil, fmt.Errorf("failed to get dynamic config: %w", err)
	}
	ctx = tenant.WithWorkflowTenantInfo(ctx, tenant.WorkflowTenantInfo{
		TenantID:   tenantID,
		ConfigRef:  ref,
		ConfigTOML: result.ConfigTOML,
	})
	rt := wr.Runtime
	defaultTenantIDs := []string{tenant.DefaultTenantID, tenant.DefaultTenantUUID.String(), ""}
	if result.ConfigTOML != "" && !slices.Contains(defaultTenantIDs, tenantID) {
		rt, err = wr.buildRuntime(tenantID, ref, result.ConfigTOML)
		if err != nil {
			return ctx, nil, fmt.Errorf("failed to build tenant runtime: %w", err)
		}
	}
	return ctx, rt, nil
}

// CreateFunctionCallMetricHook returns a FunctionHook that increments a counter per call.
func CreateFunctionCallMetricHook() scriptrt.FunctionHook {
	return func(functionName string, thread *starlark.Thread, args starlark.Tuple, kwargs []starlark.Tuple, position string) error {
		ctx, ok := scriptrt.TemporalWorkflowContextFromThread(thread)
		if !ok {
			return nil
		}
		mh := workflow.GetMetricsHandler(ctx)
		fnMetrics := mh.WithTags(map[string]string{"function": functionName})
		fnMetrics.Counter(scriptrt.MetricStarlarkFunctionCallsTotal).Inc(1)
		return nil
	}
}

// CreateFunctionErrorMetricHook returns a FunctionReturnHook that increments a counter when an error occurs.
// This includes errors that are returned to the starlark scripts wrapped in Result objects when the caller sets use_result=True.
func CreateFunctionErrorMetricHook() scriptrt.FunctionReturnHook {
	return func(functionName string, thread *starlark.Thread, result starlark.Value, callErr error) {
		useResult := "false"
		if callErr == nil {
			if wrappedResult, ok := result.(*scriptrt.Result); !ok || !wrappedResult.IsErr() {
				return
			}
			useResult = "true"
		}
		ctx, ok := scriptrt.TemporalWorkflowContextFromThread(thread)
		if !ok {
			return
		}
		mh := workflow.GetMetricsHandler(ctx)
		// Include use_result as a dimension, so we can track errors that directly led to scripts failures,
		// versus those that scripts may have handled (both could be important failures).
		fnMetrics := mh.WithTags(map[string]string{"function": functionName, "use_result": useResult})
		fnMetrics.Counter(scriptrt.MetricStarlarkFunctionCallsFailed).Inc(1)
	}
}

// NewWorkflowRunnerForReplayer creates and initializes a new WorkflowRunner for replay scenarios.
func NewWorkflowRunnerForReplayer(rt *scriptrt.Runtime, temporalClient client.Client, opts ...WorkflowRunnerOption) (*WorkflowRunner, error) {
	wr := &WorkflowRunner{
		Runtime: rt,
	}

	// Apply options
	for _, opt := range opts {
		opt(wr)
	}
	if wr.tenantRuntimeBuilder != nil {
		return nil, fmt.Errorf("WithTenantRuntimeBuilder is not supported by NewWorkflowRunnerForReplayer")
	}

	noopMeter := noop.NewMeterProvider().Meter("maestro-script-workflow")
	featureFlagSignalCounter, _ := noopMeter.Int64Counter(
		"maestro_feature_flag_signal_applied_total",
		metric.WithDescription("Count of applied ambient feature flag signals"),
	)

	swa := &scriptWorkflowActivities{
		featureFlagSignalCounter: featureFlagSignalCounter,
	}

	wr.getScriptFromIDFn = temporalutil.RegisterReplayerActivity("scriptserver", getScriptName, swa.getScriptFromID)
	wr.getLatestScriptFn = temporalutil.RegisterReplayerActivity("scriptserver", getLatestScriptName, swa.getLatestScript)
	wr.getAllFeatureFlagsFn = temporalutil.RegisterReplayerActivity("scriptserver", "get_all_feature_flags", swa.getAllFeatureFlagsFromStore)
	wr.printWorkflowLogsUrlFn = temporalutil.RegisterReplayerActivity("scriptserver", "get_workflow_logs_url", swa.printWorkflowLogsUrl)
	wr.selfInsertFn = temporalutil.RegisterReplayerActivity("scriptserver", "self_insert_workflow_run", swa.selfInsertWorkflowRun)
	wr.updateWorkflowRunScriptIDFn = temporalutil.RegisterReplayerActivity("scriptserver", "update_workflow_run_script_id", swa.updateWorkflowRunScriptID)
	wr.recordFeatureFlagSignalFn = temporalutil.RegisterReplayerActivity("scriptserver", "record_feature_flag_signal", swa.recordFeatureFlagSignal)
	wr.printFn = temporalutil.RegisterReplayerActivity("scriptserver", "print", swa.print)
	wr.selectScriptVersionFn = temporalutil.RegisterReplayerActivity("scriptserver", "select_script_version", swa.selectScriptVersion)
	wr.resolveDependencyScriptsFn = temporalutil.RegisterReplayerActivity("scriptserver", resolveDependencyScripts, swa.resolveDependencyScripts)
	wr.getDynamicConfigFn = temporalutil.RegisterReplayerActivity("scriptserver", "get_dynamic_config", swa.getDynamicConfig)
	wr.selfCompleteSkipIndexingFn = temporalutil.RegisterReplayerActivity("scriptserver", "self_complete_skip_indexing_workflow_run", swa.selfCompleteSkipIndexingWorkflowRun)
	// Provide a no-op runtime builder so the version-gated dynamic-module-loading
	// code path executes during replay, matching the original workflow execution.
	// The actual activity result comes from the replayed history.
	if wr.runtimeBuilder == nil {
		wr.runtimeBuilder = func(_ string) (*scriptrt.Runtime, error) {
			return wr.Runtime, nil
		}
	}
	return wr, nil
}

func executeOnCancelHandler(
	ctx workflow.Context,
	s *scriptrt.Session,
	fn *scriptrt.Workflow,
	args *core.ScriptWorkflowArgs,
	tm []scriptrt.ThreadModifier,
) error {
	logger := s.Logger()
	logger.Info("executing on_cancel handler")

	// Create disconnected context since workflow is canceled
	disconnectedCtx, _ := workflow.NewDisconnectedContext(ctx)

	// Override thread modifiers to use disconnected context
	cancelTm := append([]scriptrt.ThreadModifier{}, tm...)
	cancelTm = append(cancelTm, scriptrt.WithTemporalThreadModifier(disconnectedCtx))

	onCancelRes, onCancelErr := s.Execute(fn.OnCancelFn, args.FunctionArgs, cancelTm...)
	if onCancelErr != nil {
		logger.Error("on_cancel handler failed", "error", onCancelErr)
		return onCancelErr
	}

	logger.Info("on_cancel handler completed successfully")

	goValue := onCancelRes.Value()
	if goValue != nil {
		if err := workflow.SetQueryHandler(ctx, fmt.Sprintf("%s:%s", fn.OnCancelFn.Name(), scriptrt.WorkFlowQueryName), func() (any, error) {
			return validateAndFormatReturnValue(goValue, fn.OnCancelFn)
		}); err != nil {
			logger.Error("Failed to register query handler for on_cancel result", "error", err)
			return err
		}
	}

	return nil
}

// GetScriptWorkflowDefinition returns the Temporal workflow function definition.
// It uses the dependencies configured in the WorkflowRunner.
func (wr *WorkflowRunner) GetScriptWorkflowDefinition() func(ctx workflow.Context, args *core.ScriptWorkflowArgs) error {
	return func(ctx workflow.Context, args *core.ScriptWorkflowArgs) (retErr error) {
		var originalFailure error
		defer func() {
			retErr = preserveNonRetryableWorkflowError(ctx, retErr, originalFailure)
		}()
		if args.BoundHistory {
			ctx = temporalutil.WithIncidentSafety(ctx)
		}
		info := workflow.GetInfo(ctx)
		workflowID := info.WorkflowExecution.ID
		runID := info.WorkflowExecution.RunID
		startTime := info.WorkflowStartTime

		tenantUUID := tenantcontext.FromWorkflowContext(ctx)
		if tenantUUID == "" {
			tenantUUID = tenantcontext.TenantUUIDFromWorkflowMemo(info.Memo)
		}
		if tenantUUID == "" {
			tenantUUID = tenant.DefaultTenantUUID.String()
		}
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		// Propagate a pinned config ref (onboarding smoke tests) to module
		// activities so they build their modules from the draft config under
		// validation rather than the tenant's active config. No-op when unset.
		ctx = tenantcontext.WithConfigRef(ctx, args.ConfigRef)

		var previousRunID *string
		if len(args.RestartReasons) > 0 {
			// This is a Continue-As-New execution, capture previous run ID from context if available
			if prevRunID := workflow.GetInfo(ctx).ContinuedExecutionRunID; prevRunID != "" {
				previousRunID = &prevRunID
			}
		}

		scriptCtx := core.WithAttachedChildren(ctx, ctx)
		defer func() {
			if !args.SkipIndexing {
				return
			}
			if workflow.GetVersion(ctx, "self-complete-skip-indexing-run", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
				return
			}
			completedAt := workflow.Now(ctx)
			// Use a disconnected context so the activity can run when the workflow was canceled
			// (the original ctx is canceled at that point).
			disconnectedCtx, _ := workflow.NewDisconnectedContext(ctx)
			wasCanceled := ctx.Err() != nil
			if _, err := wr.selfCompleteSkipIndexingFn(disconnectedCtx, selfCompleteSkipIndexingWorkflowRunArgs{
				WorkflowID:  workflowID,
				RunID:       runID,
				CompletedAt: completedAt,
			}).Get(disconnectedCtx); err != nil {
				workflow.GetLogger(ctx).Warn("failed to record completion time for skip-indexing workflow run", "error", err)
			}
			// Cancellation can arrive while the disconnected activity is running.
			if !wasCanceled && ctx.Err() != nil {
				core.CancelAttachedChildren(scriptCtx)
			}
		}()

		v := workflow.GetVersion(ctx, "self-insert", workflow.DefaultVersion, 1)
		if v != workflow.DefaultVersion {
			if _, err := wr.selfInsertFn(ctx, selfInsertWorkflowRunArgs{
				WorkflowID:    workflowID,
				RunID:         runID,
				StartTime:     startTime,
				ScriptArgs:    args,
				PreviousRunID: previousRunID,
			}).Get(ctx); err != nil {
				// Log but never fail the workflow - indexing is observability, not critical path
				workflow.GetLogger(ctx).Warn("Failed to self-insert workflow run for indexing", "error", err)
			}
		}

		runScript := func(ctx workflow.Context) error {
			if _, err := wr.printWorkflowLogsUrlFn(ctx, printWorkflowLogsUrlArgs{
				WorkflowID: workflowID,
				RunID:      runID,
				StartTime:  startTime,
			}).Get(ctx); err != nil {
				return fmt.Errorf("failed to print workflow logs URL: %w", err)
			}

			var script *scriptrt.Script
			if args.ScriptName != "" && args.ScriptID == uuid.Nil {
				v := workflow.GetVersion(ctx, ScriptWorkflowDefBlueGreenRoutingWorkflowVersionKey, workflow.DefaultVersion, 1)
				if v == workflow.DefaultVersion {
					// Block retained for backward compatibility
					res, err := wr.getLatestScriptFn(ctx, getLatestScriptArgs{Name: args.ScriptName}).Get(ctx)
					if err != nil {
						return fmt.Errorf("failed to get latest script: %w", err)
					}
					script = res.Script
				} else {
					// Select the appropriate script version using blue-green logic.
					result, err := wr.selectScriptVersionFn(ctx, selectScriptVersionArgs{ScriptName: args.ScriptName}).Get(ctx)
					if err != nil {
						return fmt.Errorf("failed to select script version for %s: %w", args.ScriptName, err)
					}
					script = result.Script

					// Update the workflow run with the actual script ID (self-insert used uuid.Nil)
					// This is critical for blue-green distribution tracking
					_, err = wr.updateWorkflowRunScriptIDFn(ctx, updateWorkflowRunScriptIDArgs{
						WorkflowID: workflowID,
						RunID:      runID,
						ScriptID:   script.ID,
					}).Get(ctx)
					if err != nil {
						// Log but don't fail - this is for observability
						workflow.GetLogger(ctx).Warn("Failed to update workflow run script ID", "error", err)
					}
				}
			} else {
				result, err := wr.getScriptFromIDFn(ctx, getScriptFromIDArgs{ID: args.ScriptID}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to get script with ID %s: %w", args.ScriptID, err)
				}
				script = result.Script
			}

			// version gated for determinism
			var depScripts map[string]*scriptrt.Script
			if version := workflow.GetVersion(ctx, "script-load-dependency-scripts", workflow.DefaultVersion, 1); version != workflow.DefaultVersion {
				deps, err := wr.resolveDependencyScriptsFn(ctx, resolveDependencyScriptsArgs{RootScriptID: script.ID}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to resolve script dependency closure: %w", err)
				}
				resolutionPrintVersion := workflow.GetVersion(ctx, "script-load-dependency-resolution-print", workflow.DefaultVersion, 1)
				if len(deps.Resolutions) > 0 && resolutionPrintVersion != workflow.DefaultVersion {
					_, err := wr.printFn(ctx, printArgs{Message: formatDependencyResolutionSummary(deps.Resolutions)}).Get(ctx)
					if err != nil {
						return fmt.Errorf("failed to print dependency resolution summary: %w", err)
					}
				}
				depScripts = deps.DependencyScripts
			}

			// Default tenant uses the global runtime as-is. Non-default tenants
			// get a per-tenant runtime built from their TOML config.
			//
			// Version-gated to avoid non-determinism for in-flight workflows that
			// didn't have this code path when they started.
			runtime := wr.Runtime
			if wr.getDynamicConfigFn != nil && wr.runtimeBuilder != nil {
				if v := workflow.GetVersion(ctx, "dynamic-module-loading", workflow.DefaultVersion, 1); v != workflow.DefaultVersion {
					tenantID := tenantcontext.FromWorkflowContext(ctx)
					if tenantID == "" {
						tenantID = tenant.DefaultTenantID
					}
					result, err := wr.getDynamicConfigFn(ctx, getDynamicConfigArgs{TenantID: tenantID, ConfigRef: args.ConfigRef}).Get(ctx)
					if err != nil {
						return fmt.Errorf("failed to get dynamic config: %w", err)
					}

					ctx = tenant.WithWorkflowTenantInfo(ctx, tenant.WorkflowTenantInfo{
						TenantID:   tenantID,
						ConfigRef:  args.ConfigRef,
						ConfigTOML: result.ConfigTOML,
					})

					defaultTenantIDs := []string{tenant.DefaultTenantID, tenant.DefaultTenantUUID.String(), ""}
					if result.ConfigTOML != "" && !slices.Contains(defaultTenantIDs, tenantID) {
						runtime, err = wr.buildRuntime(tenantID, args.ConfigRef, result.ConfigTOML)
						if err != nil {
							return fmt.Errorf("failed to build tenant runtime: %w", err)
						}
					}
				}
			}

			opts := []scriptrt.SessionOption{
				scriptrt.WithWorkflowContext(ctx),
			}
			if depScripts != nil {
				opts = append(opts, scriptrt.WithDependencyScripts(depScripts))
			}

			s, err := runtime.LoadScript(script, opts...)
			if err != nil {
				workflow.GetLogger(ctx).Error("failed to load script", "error", err)
				return err
			}

			fn, err := s.GetWorkflow(args.FunctionName)
			if err != nil {
				// Gracefully handle NOT_FOUND workflow errors for blue-green routed executions.
				if workflow.GetVersion(ctx, ScriptWorkflowDefBlueGreenRoutingWorkflowVersionKey, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
					wr.printFn(ctx, printArgs{Message: fmt.Sprintf("blue-green routed script version does not contain workflow %s. skipping execution", args.FunctionName)}).Get(ctx)
					return nil
				}

				return fmt.Errorf("couldn't find workflow with name %s: %w", args.FunctionName, err)
			}

			if span, ok := opentelemetry.SpanFromWorkflowContext(ctx); ok {
				span.SetAttributes(
					attribute.String("script_name", script.Name),
					attribute.String("script_workflow_name", fn.MainFn.Name()),
				)
			}

			// Create thread local storage and store in context
			tls := scriptrt.NewThreadLocalStorage(args.ClusterID, args.DatacenterID)
			// args.ScriptName is empty when the run is started by script ID, so
			// the name comes from the resolved script
			tls.SetRunningWorkflow(scriptrt.RunningWorkflow{ScriptID: script.ID, ScriptName: script.Name, Workflow: args.FunctionName})
			ctx = scriptrt.WithThreadLocalStorageInContext(ctx, tls)

			// Set up thread modifiers
			tm := []scriptrt.ThreadModifier{
				scriptrt.WithTemporalThreadModifier(ctx),
			}
			if wr.hook != nil {
				tm = append(tm, scriptrt.WithFunctionHooks(wr.hook))
			}
			if wr.postCallHook != nil {
				tm = append(tm, scriptrt.WithFunctionReturnHooks(wr.postCallHook))
			}

			var functionHooks []scriptrt.FunctionHook
			if args.BoundHistory {
				functionHooks = append(functionHooks, incidentHistoryGuard)
			}

			// Always collect a call-count metric per Starlark function invocation
			functionHooks = append(functionHooks, CreateFunctionCallMetricHook())

			// Fetch flags and initialize + start listener via package helper
			if v := workflow.GetVersion(ctx, "ambient-feature-flags", workflow.DefaultVersion, 3); v != workflow.DefaultVersion {
				res, getFErr := wr.getAllFeatureFlagsFn(ctx, getAllFeatureFlagsFromStoreArgs{}).Get(ctx)
				if getFErr != nil {
					return fmt.Errorf("failed to get feature flags: %w", getFErr)
				}

				if v2 := workflow.GetVersion(ctx, "ambient-ff-interceptor", workflow.DefaultVersion, 1); v2 != workflow.DefaultVersion {
					// Add ambient feature flag gating
					functionHooks = append(functionHooks, CreateAmbientFeatureFlagHook())
				}

				if ffErr := SetupAmbientFeatureFlags(ctx, res.Flags, func(wctx workflow.Context, flagName string, enabled bool, flagChangeReason string) {
					// Record metric via activity
					_, metricErr := wr.recordFeatureFlagSignalFn(wctx, recordFeatureFlagSignalArgs{
						FlagName:     flagName,
						Enabled:      enabled,
						ClusterID:    args.ClusterID,
						DatacenterID: args.DatacenterID,
						Reason:       flagChangeReason,
					}).Get(wctx)
					if metricErr != nil {
						workflow.GetLogger(wctx).Error("failed to record feature flag signal", "error", metricErr)
					}
				}); ffErr != nil {
					return ffErr
				}
				if regFFQErr := RegisterAmbientFeatureFlagQueries(ctx); regFFQErr != nil {
					return fmt.Errorf("failed to register ambient feature flag queries: %w", regFFQErr)
				}
			}

			if len(functionHooks) > 0 {
				tm = append(tm, scriptrt.WithFunctionHooks(functionHooks...))
			}
			// A rejecting before-hook must not leave a span without a matching return.
			if wr.traceFunctions {
				traceCall, traceReturn := functionTracingHooks(ctx)
				tm = append(tm, scriptrt.WithFunctionHooks(traceCall), scriptrt.WithFunctionReturnHooks(traceReturn))
			}
			// Always install error metric handler
			tm = append(tm, scriptrt.WithFunctionReturnHooks(CreateFunctionErrorMetricHook()))

			// Set up query handler if available
			if fn.QueryFn != nil {
				err = workflow.SetQueryHandler(ctx, fmt.Sprintf("%s:%s", fn.QueryFn.Name(), scriptrt.WorkFlowQueryName), func() (any, error) {
					return queryHandler(ctx, s, fn.QueryFn, args)
				})
				if err != nil {
					return fmt.Errorf("failed to register query handler: %w", err)
				}
			}

			// Execute the main workflow function
			res, err := s.Execute(fn.MainFn, args.FunctionArgs, tm...)
			// Recovery/submission ambiguity must not re-enter action handlers.
			if escalation := temporalutil.IncidentEscalation(ctx); escalation != nil {
				return escalation
			}
			if err == nil {
				goValue := res.Value()
				if goValue != nil {
					err = workflow.SetQueryHandler(ctx, fmt.Sprintf("%s:%s", fn.MainFn.Name(), scriptrt.WorkFlowQueryName), func() (any, error) {
						return validateAndFormatReturnValue(goValue, fn.MainFn)
					})
					if err != nil {
						return fmt.Errorf("failed to register query handler: %w", err)
					}
				}
				return nil
			}

			// History exhaustion must not re-enter a handler that can submit actions.
			if args.BoundHistory && temporalutil.HistoryBudgetReached(ctx) {
				return temporalutil.HistoryBudgetError()
			}

			// Error handling begins here
			logger := s.Logger()
			logger.Error("workflow function failed", "error", err)

			if fn.OnCancelFn != nil && errors.Is(ctx.Err(), workflow.ErrCanceled) {
				onCancelErr := executeOnCancelHandler(ctx, s, fn, args, tm)
				if onCancelErr != nil {
					err = errors.Join(err, onCancelErr)
				}
				// When cancel was already pending as main_workflow exited, on_failure
				// would trigger a second on_cancel call via the retry loop. Skip it for
				// new workflows. Old workflows replay with DefaultVersion and fall through
				// to preserve their recorded history.
				if fn.OnErrorFn != nil && workflow.GetVersion(ctx, "script-workflow-cancel-skips-failure", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
					if onCancelErr != nil {
						return err
					}
					return nil
				}
			}

			// Without on_cancel, on_failure would run on the canceled context, where its
			// activities fail. Cancel work belongs in on_cancel. Old workflows replay with
			// DefaultVersion and keep retrying.
			cancelSkipsFailure := func() bool {
				return fn.OnCancelFn == nil && errors.Is(ctx.Err(), workflow.ErrCanceled) &&
					workflow.GetVersion(ctx, "script-workflow-cancel-skips-failure-without-on-cancel", workflow.DefaultVersion, 1) != workflow.DefaultVersion
			}

			// The joined cancel closes the run as canceled even when the script turned
			// the cancellation into a plain error.
			if fn.OnErrorFn != nil && cancelSkipsFailure() {
				return fmt.Errorf("error encountered while running starlark: %w", errors.Join(err, ctx.Err()))
			}

			// Handle error by executing on_failure if available
			if fn.OnErrorFn != nil {
				workflow.GetMetricsHandler(ctx).Counter(scriptrt.MetricOnFailureHandlerInvokedTotal).Inc(1)
				errorHistory := []string{err.Error()}

				// Maximum number of retry attempts for on_failure handling
				const maxRetryAttempts = 20
				var onFailureRes *scriptrt.ExecuteHandle
				var onErrorErr error
				var lastOnFailureErr error

				onFailureRuntime := wr.Runtime
				if workflow.GetVersion(ctx, "script-workflow-on-failure-tenant-runtime", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
					onFailureRuntime = s.Runtime()
				}
				argTypes, argTypesErr := scriptrt.NewArgTypes(onFailureRuntime, fn.OnErrorFn)
				// Handlers that declare error or errors under Kwargs received neither before this version.
				errorKwargs := workflow.GetVersion(ctx, "script-workflow-on-failure-error-kwargs", workflow.DefaultVersion, 1) != workflow.DefaultVersion

				for retryCount := 0; retryCount < maxRetryAttempts; retryCount++ {
					if wr.analysisLog != nil {
						// Capture the exact moment when the interpreter bailed out
						bailoutTime := workflow.Now(ctx)
						wr.analysisLog.AppendOnFailureHandlerStarted(
							errorHistory,
							errorHistory[len(errorHistory)-1],
							retryCount+1,
							bailoutTime,
						)
					}

					errorArgs := args.FunctionArgs.Copy()

					if argTypesErr == nil {
						errorArgs.Types = argTypes
						for name, at := range wfutil.Iterate(argTypes.Args) {
							if !at.Positional && !errorKwargs {
								continue
							}
							if name == "errors" && at.Type == "list[string]" {
								errorArgs.AddKwarg("errors", errorHistory)
							} else if name == "error" && at.Type == "string" {
								if len(errorHistory) > 0 {
									errorArgs.AddKwarg("error", errorHistory[len(errorHistory)-1])
								}
							}
						}
					}

					onFailureRes, onErrorErr = s.Execute(fn.OnErrorFn, errorArgs, tm...)
					if onErrorErr == nil {
						break
					}

					// Check if this is a cancellation event disguised as an error
					if fn.OnCancelFn != nil && errors.Is(ctx.Err(), workflow.ErrCanceled) {
						logger.Info("workflow cancelled during on_failure retry, calling on_cancel handler")
						onCancelErr := executeOnCancelHandler(ctx, s, fn, args, tm)
						if onCancelErr != nil {
							return errors.Join(err, onCancelErr)
						}
						return nil
					}
					if cancelSkipsFailure() {
						return fmt.Errorf("on_failure handler canceled on attempt %d: %w, original error: %w",
							retryCount+1, onErrorErr, errors.Join(err, ctx.Err()))
					}

					lastOnFailureErr = onErrorErr
					logger.Error("On-failure handler failed",
						"error", onErrorErr,
						"retry_attempt", retryCount,
						"max_attempts", maxRetryAttempts)

					errorHistory = append(errorHistory, onErrorErr.Error())

				}

				if onErrorErr != nil {
					originalFailure = err
					return fmt.Errorf("on_failure handler failed after %d attempts: %w, original error: %w",
						maxRetryAttempts, lastOnFailureErr, err)
				}

				// If the on_failure handler completes successfully, consider the workflow handled
				// Any recursive re-entry would have happened inside the on_failure handler
				logger.Info("On-failure handler completed successfully")

				goValue := onFailureRes.Value()
				if goValue != nil {
					regErr := workflow.SetQueryHandler(ctx, fmt.Sprintf("%s:%s", fn.OnErrorFn.Name(), scriptrt.WorkFlowQueryName), func() (any, error) {
						return validateAndFormatReturnValue(goValue, fn.OnErrorFn)
					})
					if regErr != nil {
						logger.Error("Failed to register query handler for on_failure result", "error", regErr)
					}
				}

				return nil
			}

			return fmt.Errorf("error encountered while running starlark: %w", err)
		}

		runScriptWorkflow := func(scriptCtx workflow.Context) error {
			err := runScript(scriptCtx)
			// Only a cancelled workflow cancels its children. The control loop
			// below also cancels scriptCtx when it restarts the workflow.
			if ctx.Err() != nil {
				core.CancelAttachedChildren(scriptCtx)
			}
			return err
		}

		if workflow.GetVersion(ctx, "script-workflow-control", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
			return runScriptWorkflow(scriptCtx)
		}

		cctx, cancel := workflow.WithCancel(scriptCtx)
		fut, setter := workflow.NewFuture(cctx)
		defer cancel()

		workflow.Go(cctx, func(ctx workflow.Context) {
			setter.SetError(runScriptWorkflow(ctx))
			// NOTE: not calling workflow.AllHandlersFinished(ctx) here
			// because we don't want to wait for signals to get to their
			// handlers (which could be a very long time)
		})

		selector := workflow.NewSelector(ctx)
		var reterr error
		selector.AddFuture(fut, func(f workflow.Future) {
			reterr = f.Get(ctx, nil)
		})

		var rawCommand string
		selector.AddReceive(workflow.GetSignalChannel(cctx, ScriptWorkflowControlSignalName), func(c workflow.ReceiveChannel, more bool) {
			c.Receive(ctx, &rawCommand)
		})
		for {
			selector.Select(ctx)

			if reterr != nil {
				return reterr
			}
			if rawCommand == "" {
				// script execution suceeded
				return nil
			}
			// command could have args encoded as a URI
			command, commandArgs := ParseScriptWorkflowControlCommand(rawCommand)

			workflow.GetLogger(ctx).Info("received worflow control signal", "command", rawCommand)
			switch command {
			case ScriptWorkflowControlCommandNop:
				// do nothing
			case ScriptWorkflowControlCommandRestartWithLatest:
				// A cancelled workflow finishes its cancellation, including
				// cancelling its attached children, instead of restarting.
				// Runs that started earlier recorded no marker and restart.
				if ctx.Err() != nil && workflow.GetVersion(ctx, "ignore-restart-after-cancel", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
					workflow.GetLogger(ctx).Info("ignoring workflow control signal after cancellation", "command", rawCommand)
					rawCommand = ""
					continue
				}
				if args.BoundHistory {
					return fmt.Errorf("incident workflows cannot restart from the script entrypoint; retain claim ownership and use operator recovery")
				}
				reason := commandArgs.Get("reason")
				return fmt.Errorf("%s: %w", reason, workflow.NewContinueAsNewError(ctx,
					core.ScriptWorkflowName,
					&core.ScriptWorkflowArgs{
						ScriptID:     uuid.Nil,
						ScriptName:   args.ScriptName,
						FunctionName: args.FunctionName,
						FunctionArgs: args.FunctionArgs,
						ClusterID:    args.ClusterID,
						DatacenterID: args.DatacenterID,
						ConfigRef:    args.ConfigRef,
						// running list of why the workflow was restarted, first item is most recent.
						RestartReasons: append([]string{reason}, args.RestartReasons...),
					}))
			default:
				return fmt.Errorf("unknown script workflow command %q", command)
			}
		}
	}
}

// Script handlers run before this boundary. Only an unhandled, already terminal
// application failure should disable workflow retries; wrapping it for Starlark
// context must not turn it into a retryable failure during Temporal conversion.
func preserveNonRetryableWorkflowError(ctx workflow.Context, err, originalFailure error) error {
	if err == nil || ctx.Err() != nil || temporal.IsCanceledError(err) || workflow.IsContinueAsNewError(err) {
		return err
	}
	timedOut := temporal.IsTimeoutError(err)
	// Only exhausted on_failure paths set originalFailure. A timeout on
	// either side of that combined error can hide a terminal failure on the other.
	if timedOut && originalFailure == nil {
		return err
	}
	appErr := findNonRetryableApplicationError(err)
	if appErr == nil {
		return err
	}
	version := workflow.GetVersion(ctx, "script-workflow-preserve-nonretryable-errors", workflow.DefaultVersion, 2)
	// Previous timeout paths recorded no marker and must keep their old outcome
	// during replay. Version 1 also retains its original timeout precedence.
	if version == workflow.DefaultVersion || (version < 2 && timedOut) {
		return err
	}
	// Existing histories retain handler-first selection. New runs preserve the
	// original terminal failure even when the recovery handler times out.
	original := findNonRetryableApplicationError(originalFailure)
	if version >= 2 && original != nil {
		appErr = original
	}
	// Temporal serializes only single-error unwrap chains. Keep the full script
	// context in the message and the original typed failure as the cause, so an
	// errors.Join from Starlark or a failed on_failure handler cannot erase it.
	return temporal.NewNonRetryableApplicationError(err.Error(), appErr.Type(), appErr)
}

func findNonRetryableApplicationError(err error) *temporal.ApplicationError {
	if appErr, ok := err.(*temporal.ApplicationError); ok && appErr.NonRetryable() {
		return appErr
	}
	switch err := err.(type) {
	case interface{ Unwrap() []error }:
		for _, cause := range err.Unwrap() {
			if appErr := findNonRetryableApplicationError(cause); appErr != nil {
				return appErr
			}
		}
	case interface{ Unwrap() error }:
		return findNonRetryableApplicationError(err.Unwrap())
	}
	return nil
}

// queryHandler executes the Starlark query function.
func queryHandler(ctx workflow.Context, s *scriptrt.Session, fn *starlark.Function, args *core.ScriptWorkflowArgs) (any, error) {
	// Note: Query handlers cannot execute activities or start child workflows.
	// Hooks likely don't make sense or aren't easily applicable here as query handlers
	// run in a different context. We'll execute without the hook modifier.
	res, err := s.Execute(fn, args.FunctionArgs, scriptrt.WithTemporalThreadModifier(ctx))
	if err != nil {
		// It's often better not to error here, but return the error state as part of the query result.
		// However, we'll stick to the original behavior for now.
		workflow.GetLogger(ctx).Error("Error executing query handler", "function", fn.Name(), "error", err)
		return nil, fmt.Errorf("error encountered while running query starlark function %q: %w", fn.Name(), err)
	}

	return validateAndFormatReturnValue(res.Value(), fn)
}

func validateAndFormatReturnValue(goValue any, fn *starlark.Function) (any, error) {
	returnType := scriptrt.ParseReturnType(fn)

	if returnType != "" {
		err := scriptrt.ValidateType(goValue, returnType)
		if err != nil {
			return nil, fmt.Errorf("error encountered while parsing query result: %w", err)
		}
	}

	if anyVal, ok := goValue.(map[any]any); ok {
		keys := make([]string, 0, len(anyVal))

		// this iteration order is still non-deterministic, but we immediately sort the results
		// workflowcheck doesn't get upset with this because we're not iterating over the map directly
		for k := range maps.Keys(anyVal) {
			keys = append(keys, fmt.Sprintf("%s", k))
		}
		slices.Sort(keys)

		formatted := make(map[string]any, len(anyVal))
		for _, k := range keys {
			formatted[k] = anyVal[k]
		}

		goValue = formatted
	}

	return goValue, nil
}

func ParseScriptWorkflowControlCommand(s string) (string, url.Values) {
	if u, err := url.Parse(s); err == nil {
		return u.Path, u.Query()
	}
	return s, make(url.Values)
}

func MakeScriptWorkflowControlCommand(s string, vals url.Values) string {
	return (&url.URL{
		Path:     s,
		RawQuery: vals.Encode(),
	}).RequestURI()
}
