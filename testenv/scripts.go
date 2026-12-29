// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/toposort"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// GetScript retrieves a script by its name from the Remediation Orchestrator instance.
func (env *Environment) GetScript(scriptName string) (*scriptrt.Script, error) {
	getScriptURL, err := url.JoinPath(env.ServerURL, "api/v1/script", scriptName)
	if err != nil {
		return nil, fmt.Errorf("failed to construct get script URL: %w", err)
	}

	req, err := http.NewRequestWithContext(env.ctx, http.MethodGet, getScriptURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create get script request: %w", err)
	}

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute get script request for %s: %w", scriptName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, readErr := io.ReadAll(resp.Body)
		body := ""
		if readErr == nil {
			body = string(bodyBytes)
		}
		if resp.StatusCode == http.StatusNotFound {
			return nil, fmt.Errorf("script %q not found (status %d): %s", scriptName, resp.StatusCode, body)
		}
		return nil, fmt.Errorf("got status %d when getting script %q: %s", resp.StatusCode, scriptName, body)
	}

	var script scriptrt.Script
	if err := json.NewDecoder(resp.Body).Decode(&script); err != nil {
		return nil, fmt.Errorf("failed to decode script response for %s: %w", scriptName, err)
	}

	return &script, nil
}

func (env *Environment) AddScript(scriptName, script string) error {
	addScriptURL, err := url.JoinPath(env.ServerURL, "api/v1/script", scriptName)
	if err != nil {
		return fmt.Errorf("failed to join url path: %w", err)
	}

	resp, err := http.Post(addScriptURL, "application/json", bytes.NewReader([]byte(script)))
	if err != nil {
		return fmt.Errorf("failed to post add script: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when adding script: %s", resp.StatusCode, string(body))
	}

	return nil
}

// AddScriptWithTenant uploads a script with a tenant UUID header set.
func (env *Environment) AddScriptWithTenant(scriptName, script, tenantUUID string) error {
	addScriptURL, err := url.JoinPath(env.ServerURL, "api/v1/script", url.PathEscape(scriptName))
	if err != nil {
		return fmt.Errorf("failed to join url path: %w", err)
	}

	req, err := http.NewRequest(http.MethodPost, addScriptURL, bytes.NewReader([]byte(script)))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if tenantUUID != "" {
		req.Header.Set("X-Tenant-UUID", tenantUUID)
	}

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		return fmt.Errorf("failed to post add script: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when adding script: %s", resp.StatusCode, string(body))
	}

	return nil
}

// SeedScripts installs test fixtures in dependency order without adopting a
// bundle release. Each script is uploaded separately to the default tenant.
func (env *Environment) SeedScripts(scripts map[string]string) error {
	deps := make(map[string][]string, len(scripts))
	for name, source := range scripts {
		names, err := scriptrt.ExtractLoadScriptNames(name, source)
		if err != nil {
			return fmt.Errorf("parse fixture %q: %w", name, err)
		}
		deps[name] = names
	}
	order, err := toposort.Sort(deps)
	if err != nil {
		return fmt.Errorf("order script fixtures: %w", err)
	}

	ctx := tenantcontext.WithTenantUUIDInContext(env.ctx, tenant.DefaultTenantUUID.String())
	for _, name := range order {
		current, err := env.fixtureIsCurrent(ctx, name, scripts[name], deps[name])
		if err != nil {
			return fmt.Errorf("check fixture %q: %w", name, err)
		}
		if current {
			continue
		}
		if err := env.AddScriptWithTenant(name, scripts[name], ""); err != nil {
			return fmt.Errorf("install fixture %q: %w", name, err)
		}
	}
	return nil
}

func (env *Environment) fixtureIsCurrent(ctx context.Context, name, source string, deps []string) (bool, error) {
	latest, err := env.Store.GetLatestVersionOfScript(ctx, name)
	if errors.Is(err, store.ErrRowNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if latest.ContentsSHA256 != scriptrt.ContentsToHash(source) {
		return false, nil
	}

	// An unchanged script still needs a new revision if any load() target changed.
	current, err := env.Store.GetScriptDependencies(ctx, latest.ID)
	if err != nil {
		return false, err
	}
	want := make([]scriptrt.DependencyEdge, len(deps))
	for i, dep := range deps {
		script, err := env.Store.GetLatestVersionOfScript(ctx, dep)
		if err != nil {
			return false, fmt.Errorf("resolve dependency %q: %w", dep, err)
		}
		want[i] = scriptrt.DependencyEdge{Name: dep, DependencyScriptID: script.ID}
	}
	return scriptrt.DependencyEdgesEqual(current, want), nil
}

func (env *Environment) DeleteScript(scriptName string) error {
	deleteScriptURL, err := url.JoinPath(env.ServerURL, "api/v1/script", scriptName)
	if err != nil {
		return fmt.Errorf("failed to join url path: %w", err)
	}

	req, err := http.NewRequest(http.MethodDelete, deleteScriptURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create delete request: %w", err)
	}

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		return fmt.Errorf("failed to execute delete script request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when deleting script: %s", resp.StatusCode, string(body))
	}

	return nil
}

func (env *Environment) UpdateVersionPercentage(scriptID uuid.UUID, designation string, percentage int) error {
	updateURL, err := url.JoinPath(env.ServerURL, "api/v1/script/version", scriptID.String(), "update-percentage")
	if err != nil {
		return fmt.Errorf("failed to join url path: %w", err)
	}

	// Create form data
	formData := url.Values{}
	formData.Set("designation", designation)
	formData.Set("percentage", fmt.Sprintf("%d", percentage))

	req, err := http.NewRequest(http.MethodPost, updateURL, strings.NewReader(formData.Encode()))
	if err != nil {
		return fmt.Errorf("failed to create update request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	// Concurrent updates can queue behind advisory locks; allow enough time for serialized completion.
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return fmt.Errorf("failed to update version percentage: %w", err)
	}
	defer resp.Body.Close()

	// Endpoint returns 303 See Other on success (redirect)
	if resp.StatusCode != http.StatusSeeOther && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when updating version percentage: %s", resp.StatusCode, string(body))
	}

	return nil
}

func (env *Environment) SetStableDesignation(scriptID uuid.UUID, percentage int) error {
	setURL, err := url.JoinPath(env.ServerURL, "api/v1/script/version", scriptID.String(), "update-percentage")
	if err != nil {
		return fmt.Errorf("failed to join url path: %w", err)
	}

	formData := url.Values{}
	formData.Set("percentage", fmt.Sprintf("%d", percentage))
	formData.Set("designation", "stable")

	req, err := http.NewRequest(http.MethodPost, setURL, strings.NewReader(formData.Encode()))
	if err != nil {
		return fmt.Errorf("failed to create set-stable request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	client := &http.Client{
		Timeout: 30 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to set stable designation: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusSeeOther {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when setting stable designation: %s", resp.StatusCode, string(body))
	}

	return nil
}

// ErrWorkflowRejected reports a workflow start the script API rejected at its
// concurrency limit.
var ErrWorkflowRejected = errors.New("workflow execution rejected due to concurrency limits")

// StartWorkflow starts a script workflow through the script API, as a user
// does, sending args as the JSON body and header with the request.
func (env *Environment) StartWorkflow(scriptName, funcName string, args any, header http.Header) (client.WorkflowRun, error) {
	body := []byte(`{}`)
	if args != nil {
		var err error
		if body, err = json.Marshal(args); err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(env.ctx, http.MethodPost, fmt.Sprintf("%s/api/v1/script/%s/%s", env.ServerURL, url.PathEscape(scriptName), url.PathEscape(funcName)), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	maps.Copy(req.Header, header)
	res, err := env.HTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusTooManyRequests {
		body, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("%w: %s", ErrWorkflowRejected, body)
	}
	if res.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("did not get status accepted when creating new workflow, got %d: %s", res.StatusCode, body)
	}
	var output map[string]string
	if err := json.NewDecoder(res.Body).Decode(&output); err != nil {
		return nil, err
	}
	if output["workflow_id"] == "" {
		return nil, errors.New("did not get workflow id in the output of starting a script")
	}
	return env.TemporalService.GetClient().GetWorkflow(env.ctx, output["workflow_id"], output["run_id"]), nil
}

func (env *Environment) QueryWorkflow(workflowID, runID, funcName string, valuePtr interface{}) error {
	queryType := fmt.Sprintf("%s:%s", funcName, scriptrt.WorkFlowQueryName)
	val, err := env.TemporalService.GetClient().QueryWorkflow(env.ctx, workflowID, runID, queryType, nil)
	if err != nil {
		return fmt.Errorf("failed to query workflow: %w", err)
	}

	if val.HasValue() {
		return val.Get(valuePtr)
	}

	return fmt.Errorf("no value returned from query workflow")
}

func (env *Environment) ReplayExecuteFunctionWorkflow(cr client.WorkflowRun) error {
	var interceptors []interceptor.WorkerInterceptor
	if env.Config.SkipSleep {
		interceptors = append(interceptors, &skipSleep{env: env})
	}
	_, err := scriptworkflow.Replay(
		env.ctx,
		env.TemporalService.GetClient(),
		log.NewStructuredLogger(env.logger),
		env.Runtime,
		cr.GetID(),
		cr.GetRunID(),
		scriptworkflow.WithWorkflow(
			env.executeFunctionWorkflow,
			workflow.RegisterOptions{Name: executeFunctionWorkflowName},
		),
		scriptworkflow.WithWorkflow(
			env.executeFunctionDurableWorkflow,
			workflow.RegisterOptions{Name: executeFunctionDurableWorkflowName},
		),
		scriptworkflow.WithReplayInterceptors(interceptors...),
	)
	return err
}

func (env *Environment) AddModule(moduleName string, module scriptrt.Module) {
	opt := scriptrt.WithModule(moduleName, module)
	env.Config.AdditionalModules = append(env.Config.AdditionalModules, opt)
	env.Runtime.LoadModules(scriptrt.NewModules(opt))
}

// Context returns the test environment's context with timeout
// Tests should use this context when waiting for workflows to ensure proper timeouts
func (env *Environment) Context() context.Context {
	return env.ctx
}

// HTTPClient returns an HTTP client for making API requests to the test server
func (env *Environment) HTTPClient() *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
	}
}

// Logger returns the test environment's logger
func (env *Environment) Logger() *slog.Logger {
	return env.logger
}

const (
	executeFunctionWorkflowName        = "execute_function"
	executeFunctionDurableWorkflowName = "execute_function_durable"
)

func (env *Environment) RegisterExecuteFunctionWorkflow(clusterID, datacenterID string) {
	executeFunctionWorkflow := func(
		ctx workflow.Context,
		script *scriptrt.Script,
		funcName string,
		scriptArgs *scriptrt.Args,
		dependencyScripts map[string]*scriptrt.Script,
	) (any, error) {
		// Create a session with the workflow context and load() dependency scripts
		session, err := env.Runtime.LoadScript(script,
			scriptrt.WithWorkflowContext(ctx),
			scriptrt.WithDependencyScripts(dependencyScripts),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to load script %s: %w", script.Name, err)
		}

		// Get the Starlark function
		starlarkFnVal, err := session.GetGlobal(funcName)
		if err != nil {
			return nil, fmt.Errorf("failed to get global function %s from script %s: %w", funcName, script.Name, err)
		}
		if starlarkFnVal == nil {
			return nil, fmt.Errorf("function %s not found in script %s", funcName, script.Name)
		}

		starlarkFn, ok := starlarkFnVal.(*starlark.Function)
		if !ok {
			return nil, fmt.Errorf("%s in script %s is not a Starlark function", funcName, script.Name)
		}

		// Create thread local storage and store in context
		tls := scriptrt.NewThreadLocalStorage(clusterID, datacenterID)
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, tls)

		// Get initial flags from the store and initialize ambient feature flags
		ffRes, ffErr := env.getAllFeatureFlagsFn(ctx, getAllFeatureFlagsFromStoreArgs{}).Get(ctx)
		if ffErr != nil {
			return nil, fmt.Errorf("failed to get feature flags: %w", ffErr)
		}
		if err = scriptworkflow.SetupAmbientFeatureFlags(ctx, ffRes.Flags); err != nil {
			return nil, fmt.Errorf("failed to setup ambient feature flags: %w", err)
		}

		// Execute with ThreadModifier to ensure workflow context is available
		handle, err := session.Execute(starlarkFn, scriptArgs,
			scriptrt.WithTemporalThreadModifier(ctx),
			scriptrt.WithFunctionHooks(env.recordCall),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to execute Starlark function %s: %w", funcName, err)
		}

		return handle.Value(), nil
	}
	env.executeFunctionWorkflow = executeFunctionWorkflow
	env.TemporalWorker.RegisterWorkflow(executeFunctionWorkflowName, executeFunctionWorkflow)
	// A separate workflow type records the result encoding in history, so replay
	// does not depend on an environment flag or change legacy Go-test results.
	env.executeFunctionDurableWorkflow = func(ctx workflow.Context, script *scriptrt.Script, funcName string, args *scriptrt.Args, dependencies map[string]*scriptrt.Script) (any, error) {
		result, err := executeFunctionWorkflow(ctx, script, funcName, args, dependencies)
		if err != nil {
			return nil, err
		}
		return &scriptrt.DurableValue{Value: result}, nil
	}
	env.TemporalWorker.RegisterWorkflow(executeFunctionDurableWorkflowName, env.executeFunctionDurableWorkflow)
}

// recordCall records module function calls, which the runtime names
// module.function. Replayed calls were recorded when they first ran.
func (env *Environment) recordCall(name string, thread *starlark.Thread, args starlark.Tuple, kwargs []starlark.Tuple, _ string) error {
	ctx, inWorkflow := scriptrt.TemporalWorkflowContextFromThread(thread)
	if inWorkflow {
		// Mark before filtering calls or replay so builtin sleeps use the same branch.
		markScriptSleepBranch(ctx)
	}
	module, _, ok := strings.Cut(name, ".")
	if !ok || !env.Runtime.ModuleLoaded(module) {
		return nil
	}
	if !inWorkflow || workflow.IsReplaying(ctx) {
		return nil
	}
	call := Call{
		Name: name, Args: make([]any, len(args)), Kwargs: make(map[string]any, len(kwargs)),
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID, Time: workflow.Now(ctx),
	}
	for i, arg := range args {
		value, err := scriptrt.FromStarValue(arg)
		if err != nil {
			return fmt.Errorf("record %s argument %d: %w", name, i, err)
		}
		call.Args[i] = value
	}
	for _, kwarg := range kwargs {
		key, _ := starlark.AsString(kwarg[0])
		value, err := scriptrt.FromStarValue(kwarg[1])
		if err != nil {
			return fmt.Errorf("record %s argument %s: %w", name, key, err)
		}
		call.Kwargs[key] = value
	}
	env.callsMu.Lock()
	defer env.callsMu.Unlock()
	env.calls = append(env.calls, call)
	return nil
}

// Calls returns every module function call the environment's scripts made,
// in order.
func (env *Environment) Calls() []Call {
	env.callsMu.Lock()
	defer env.callsMu.Unlock()
	return slices.Clone(env.calls)
}

// ExecuteStarlarkFunction executes a specific function from a Starlark script within a Temporal test workflow
// and returns the workflow run so callers can replay it.
func ExecuteStarlarkFunction[T any](
	env *Environment,
	scriptName string,
	funcName string,
	args map[string]any,
) (T, client.WorkflowRun, error) {
	return executeStarlarkFunction[T](env, scriptName, funcName, args, executeFunctionWorkflowName, time.Minute)
}

// ExecuteStarlarkFunctionDurable preserves concrete result types when the caller
// cannot supply a Go result type, including inside heterogeneous lists and maps.
// The run has no timeout of its own; the environment's context bounds the wait.
func ExecuteStarlarkFunctionDurable(env *Environment, scriptName, funcName string, args map[string]any) (scriptrt.DurableValue, client.WorkflowRun, error) {
	return executeStarlarkFunction[scriptrt.DurableValue](env, scriptName, funcName, args, executeFunctionDurableWorkflowName, 0)
}

func executeStarlarkFunction[T any](env *Environment, scriptName, funcName string, args map[string]any, workflowName string, runTimeout time.Duration) (T, client.WorkflowRun, error) {
	var result T

	script, err := env.Store.GetLatestVersionOfScript(env.ctx, scriptName)
	if err != nil {
		return result, nil, fmt.Errorf("failed to fetch script %s from store: %w", scriptName, err)
	}

	dependencyScripts, err := scriptrt.ResolveLoadDependencyScripts(env.ctx, env.Store, script)
	if err != nil {
		return result, nil, fmt.Errorf("failed to resolve dependency scripts for %s: %w", scriptName, err)
	}

	// Create a session with dependency scripts so load() resolves.
	session, err := env.Runtime.LoadScript(script, scriptrt.WithDependencyScripts(dependencyScripts))
	if err != nil {
		return result, nil, fmt.Errorf("failed to load script %s: %w", script.Name, err)
	}

	// Get the Starlark function
	starlarkFnVal, err := session.GetGlobal(funcName)
	if err != nil {
		return result, nil, fmt.Errorf("failed to get global function %s from script %s: %w", funcName, script.Name, err)
	}
	if starlarkFnVal == nil {
		return result, nil, fmt.Errorf("function %s not found in script %s", funcName, script.Name)
	}

	starlarkFn, ok := starlarkFnVal.(*starlark.Function)
	if !ok {
		return result, nil, fmt.Errorf("%s in script %s is not a Starlark function", funcName, script.Name)
	}

	// Prepare arguments
	scriptArgs, err := scriptrt.NewArgsFromMap(env.Runtime, starlarkFn, args)
	if err != nil {
		return result, nil, fmt.Errorf("failed to prepare args for %s: %w", funcName, err)
	}
	wr, err := env.TenantWorkflowExecutor.Execute(env.ctx, env.TemporalService.GetClient(), workflowexec.TenantStartRequest{ID: workflowexec.AutoID(), Options: client.StartWorkflowOptions{
		TaskQueue:          core.ScriptWorkflowName,
		WorkflowRunTimeout: runTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	}}, workflowName, script, funcName, scriptArgs, dependencyScripts)
	if err != nil {
		return result, nil, fmt.Errorf("failed to execute workflow: %w", err)
	}

	err = wr.Get(env.ctx, &result)
	if err != nil {
		return result, wr, err
	}

	return result, wr, nil
}

// CollectMetrics collects all metrics from the OTEL in-memory reader
func (env *Environment) CollectMetrics(ctx context.Context) (*metricdata.ResourceMetrics, error) {
	var rm metricdata.ResourceMetrics
	err := env.MetricReader.Collect(ctx, &rm)
	if err != nil {
		return nil, fmt.Errorf("failed to collect metrics: %w", err)
	}
	return &rm, nil
}

// FindMetric searches for a metric by name in the collected metrics.
// Returns the metric data if found, or nil if not found.
func (env *Environment) FindMetric(rm *metricdata.ResourceMetrics, metricName string) *metricdata.Metrics {
	for _, sm := range rm.ScopeMetrics {
		for i := range sm.Metrics {
			if sm.Metrics[i].Name == metricName {
				return &sm.Metrics[i]
			}
		}
	}
	return nil
}

// GetMetricSum computes the sum from a metric.
// Works with int64/float64 sum types, for counters/gauges.
func (env *Environment) GetMetricSum(metric *metricdata.Metrics) (int64, error) {
	if metric == nil {
		return 0, fmt.Errorf("metric is nil")
	}

	switch data := metric.Data.(type) {
	case metricdata.Sum[int64]:
		var sum int64
		for _, dp := range data.DataPoints {
			sum += dp.Value
		}
		return sum, nil
	case metricdata.Sum[float64]:
		var sum float64
		for _, dp := range data.DataPoints {
			sum += dp.Value
		}
		return int64(sum), nil
	case metricdata.Gauge[int64]:
		var sum int64
		for _, dp := range data.DataPoints {
			sum += dp.Value
		}
		return sum, nil
	case metricdata.Gauge[float64]:
		var sum float64
		for _, dp := range data.DataPoints {
			sum += dp.Value
		}
		return int64(sum), nil
	default:
		return 0, fmt.Errorf("unsupported metric data type: %T", metric.Data)
	}
}
