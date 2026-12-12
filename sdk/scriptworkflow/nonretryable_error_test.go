// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestPreserveNonRetryableWorkflowError(t *testing.T) {
	terminal := temporal.NewNonRetryableApplicationError("terminal", "TestTerminalError", nil)
	handler := temporal.NewNonRetryableApplicationError("handler", "HandlerError", nil)
	handlerTimeout := temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil)
	for _, tc := range []struct {
		name            string
		err             error
		legacy          bool
		previousVersion bool
		originalFailure error
		wantCause       error
		wantType        string
		canceled        bool
		wantTerminal    bool
	}{
		{name: "both terminal current", err: errors.Join(handler, terminal), originalFailure: terminal, wantTerminal: true},
		{name: "both terminal version one", err: errors.Join(handler, terminal), originalFailure: terminal, previousVersion: true, wantTerminal: true, wantCause: handler, wantType: "HandlerError"},
		{name: "both terminal legacy", err: errors.Join(handler, terminal), originalFailure: terminal, legacy: true},
		{name: "wrapped terminal", err: fmt.Errorf("script: %w", terminal), wantTerminal: true},
		{name: "legacy terminal", err: fmt.Errorf("script: %w", terminal), legacy: true},
		{name: "success"},
		{name: "ordinary failure", err: errors.New("ordinary")},
		{name: "retryable application", err: temporal.NewApplicationError("retryable", "TestRetryableError")},
		{name: "cancellation wins", err: errors.Join(terminal, temporal.NewCanceledError())},
		{name: "canceled context", err: terminal, canceled: true},
		{name: "timeout wins", err: errors.Join(terminal, temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil))},
		{name: "terminal original with handler timeout", err: errors.Join(handlerTimeout, terminal), originalFailure: terminal, wantTerminal: true},
		{name: "handler timeout legacy", err: errors.Join(handlerTimeout, terminal), originalFailure: terminal, legacy: true},
		{name: "handler timeout version one", err: errors.Join(handlerTimeout, terminal), originalFailure: terminal, previousVersion: true},
		{name: "retryable original with handler timeout", err: errors.Join(handlerTimeout, errors.New("retryable")), originalFailure: errors.New("retryable")},
		{name: "handler cancellation wins", err: errors.Join(temporal.NewCanceledError(), terminal), originalFailure: terminal},
		{name: "canceled context with handler timeout", err: errors.Join(handlerTimeout, terminal), originalFailure: terminal, canceled: true},
		{name: "retryable handler failure", err: errors.Join(temporal.NewApplicationError("handler", "HandlerError"), terminal), wantTerminal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			if tc.legacy {
				env.OnGetVersion("script-workflow-preserve-nonretryable-errors", workflow.DefaultVersion, 2).Return(workflow.DefaultVersion)
			} else if tc.previousVersion {
				env.OnGetVersion("script-workflow-preserve-nonretryable-errors", workflow.DefaultVersion, 2).Return(workflow.Version(1))
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				if tc.canceled {
					var cancel workflow.CancelFunc
					ctx, cancel = workflow.WithCancel(ctx)
					cancel()
				}
				got := preserveNonRetryableWorkflowError(ctx, tc.err, tc.originalFailure)
				if !tc.wantTerminal {
					if got != tc.err {
						t.Errorf("changed error: %v", got)
					}
					return nil
				}
				wantCause, wantType := tc.wantCause, tc.wantType
				if wantCause == nil {
					wantCause = terminal
				}
				if wantType == "" {
					wantType = "TestTerminalError"
				}
				app, ok := got.(*temporal.ApplicationError)
				if !ok || !app.NonRetryable() || app.Type() != wantType || app.Unwrap() != wantCause {
					t.Errorf("lost error type or cause: %v", got)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Use a real server: the workflow test environment does not implement server-side
// workflow retries, which are separate from activity retries.
func TestScriptWorkflowNonRetryableFailure(t *testing.T) {
	c := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	for _, tc := range []struct {
		name            string
		nonRetryable    bool
		body            string
		handler         string
		handlerBody     string
		handlerTerminal bool
		handlerTimeout  bool
		wantType        string
		wantCalls       int32
		wantFailure     bool
	}{
		{name: "uncaught terminal", nonRetryable: true, body: "probe.run()", wantCalls: 1, wantFailure: true},
		{name: "ordinary retryable", body: "probe.run()", wantCalls: 2, wantFailure: true},
		{name: "handled result", nonRetryable: true, body: `probe.run(maestro={"use_result": True})`, wantCalls: 1},
		{name: "handled failure", nonRetryable: true, body: "probe.run()", handler: ", on_failure=recover", wantCalls: 1},
		{name: "both failures terminal", nonRetryable: true, body: "probe.run()", handler: ", on_failure=recover", handlerBody: "probe.recover()", handlerTerminal: true, wantCalls: 1, wantFailure: true},
		{name: "only handler terminal", body: "probe.run()", handler: ", on_failure=recover", handlerBody: "probe.recover()", handlerTerminal: true, wantType: "HandlerError", wantCalls: 1, wantFailure: true},
		{name: "failed handler", nonRetryable: true, body: "probe.run()", handler: ", on_failure=recover", handlerBody: "probe.recover()", wantCalls: 1, wantFailure: true},
		{name: "timed out handler", nonRetryable: true, body: "probe.run()", handler: ", on_failure=recover", handlerBody: "probe.recover()", handlerTimeout: true, wantCalls: 1, wantFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := slogt.New(t)
			store := mockstore.NewMockStore(mockstore.MockStoreData{})
			w := worker.NewTemporalWorker(c, t.Name())
			var calls atomic.Int32
			w.RegisterActivity("probe/run", func(context.Context) error {
				calls.Add(1)
				if tc.nonRetryable {
					return temporal.NewNonRetryableApplicationError("terminal test failure", "TestTerminalError", nil)
				}
				return errors.New("retryable test failure")
			})
			w.RegisterActivity("probe/recover", func(ctx context.Context) error {
				if tc.handlerTimeout {
					// Let Temporal time out the activity so the workflow receives a
					// recorded timeout rather than a synthetic application failure.
					<-ctx.Done()
					return ctx.Err()
				}
				if tc.handlerTerminal {
					return temporal.NewNonRetryableApplicationError("terminal handler failure", "HandlerError", nil)
				}
				return errors.New("retryable handler failure")
			})
			probe := scriptrt.ModuleFunc("probe", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
				return scriptrt.StarDict{"run": scriptrt.MakeStarFn("Fail for testing.", nil, nil, func(ctx workflow.Context) error {
					ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
					return workflow.ExecuteActivity(ctx, "probe/run").Get(ctx, nil)
				}), "recover": scriptrt.MakeStarFn("Fail recovery for testing.", nil, nil, func(ctx workflow.Context) error {
					timeout := time.Minute
					if tc.handlerTimeout {
						timeout = 100 * time.Millisecond
					}
					ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: timeout, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
					return workflow.ExecuteActivity(ctx, "probe/recover").Get(ctx, nil)
				})}
			})
			rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithBuiltin(workflows.NewModule(store)), scriptrt.WithModule("probe", probe)))
			handlerBody := tc.handlerBody
			if handlerBody == "" {
				handlerBody = "pass"
			}
			script, err := store.AddNewScript(t.Context(), "failure.star", "def run():\n    \"\"\"Exercise workflow retry behavior.\"\"\"\n    "+tc.body+"\n\ndef recover():\n    \"\"\"Handle the failure.\"\"\"\n    "+handlerBody+"\n\nregister_workflow(run"+tc.handler+")\n", "test")
			if err != nil {
				t.Fatal(err)
			}
			runner, err := NewWorkflowRunner(rt, store, "", w, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			w.RegisterWorkflow(core.ScriptWorkflowName, runner.GetScriptWorkflowDefinition())
			if _, err = w.Start(); err != nil {
				t.Fatal(err)
			}
			defer w.Stop()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: t.Name(), RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Millisecond, MaximumAttempts: 2}}, core.ScriptWorkflowName, &core.ScriptWorkflowArgs{ScriptID: script.ID, ScriptName: script.Name, FunctionName: "run", FunctionArgs: &scriptrt.Args{}})
			if err != nil {
				t.Fatal(err)
			}
			err = run.Get(ctx, nil)
			if (err != nil) != tc.wantFailure {
				t.Fatalf("workflow error = %v", err)
			}
			if got := calls.Load(); got != tc.wantCalls {
				t.Errorf("activity calls = %d, want %d", got, tc.wantCalls)
			}
			if tc.wantFailure && (tc.nonRetryable || tc.handlerTerminal) {
				wantType := tc.wantType
				wantMessage := "terminal test failure"
				if wantType == "" {
					wantType = "TestTerminalError"
				} else {
					wantMessage = "terminal handler failure"
				}
				var workflowErr *temporal.WorkflowExecutionError
				if !errors.As(err, &workflowErr) {
					t.Fatalf("missing workflow error: %v", err)
				}
				app, ok := workflowErr.Unwrap().(*temporal.ApplicationError)
				if !ok || !app.NonRetryable() || app.Type() != wantType || app.Unwrap() == nil {
					t.Fatalf("lost terminal failure type or cause: %v", err)
				}
				cause, ok := app.Unwrap().(*temporal.ApplicationError)
				if !ok || !cause.NonRetryable() || cause.Type() != wantType || cause.Message() != wantMessage {
					t.Fatalf("lost recorded terminal failure during serialization: %v", app.Unwrap())
				}
			}
		})
	}
}
