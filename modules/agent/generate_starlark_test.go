// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func generationParent(mod *Module) func(workflow.Context) (map[string]string, error) {
	return func(ctx workflow.Context) (map[string]string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		repl := scriptrt.NewREPLSession(mod.runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
		value, _, err := repl.Execute(`agent.generate_starlark("Write a function that prints a marker.")`)
		if err != nil {
			return nil, err
		}
		dict, ok := value.(*starlark.Dict)
		if !ok {
			return nil, fmt.Errorf("unexpected result type %T", value)
		}
		result := map[string]string{}
		for _, pair := range dict.Items() {
			key, _ := starlark.AsString(pair[0])
			text, ok := starlark.AsString(pair[1])
			if !ok {
				return nil, fmt.Errorf("unexpected value type %T", pair[1])
			}
			result[key] = text
		}
		return result, nil
	}
}

func TestGenerateStarlarkFormatting(t *testing.T) {
	// Executing this code would fail, so a successful result also proves generation
	// never evaluates the model's code.
	const code = `fail("generated code must not run")`
	const valid = "Reasoning.\n```starlark\n" + code + "\n```"
	for _, tt := range []struct {
		name            string
		replies         []string
		wantCalls       int
		wantError       bool
		legacy          bool
		providerFailure bool
	}{
		{name: "valid first response", replies: []string{valid}, wantCalls: 1},
		{name: "corrected response", replies: []string{"private model prose", valid}, wantCalls: 2},
		{name: "missing fences", replies: []string{"private model prose"}, wantCalls: 2, wantError: true},
		{name: "unlabeled fences", replies: []string{"```\nprint(1)\n```"}, wantCalls: 2, wantError: true},
		{name: "empty fences", replies: []string{"```starlark\n```"}, wantCalls: 2, wantError: true},
		{name: "whitespace fences", replies: []string{"```starlark\n  \t\n```"}, wantCalls: 2, wantError: true},
		{name: "legacy activity retries", replies: []string{"no code", valid}, wantCalls: 2, legacy: true},
		{name: "provider retry then format correction", replies: []string{"", "no code", valid}, wantCalls: 3, providerFailure: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var requests [][]llm.Message
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var input struct {
					Messages []llm.Message `json:"messages"`
				}
				if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				index := len(requests)
				requests = append(requests, input.Messages)
				mu.Unlock()
				if tt.providerFailure && index == 0 {
					http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
					return
				}
				reply := tt.replies[min(index, len(tt.replies)-1)]
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]any{"model": "test-model", "choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": reply}, "finish_reason": "stop"}}}); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(server.Close)
			model, err := llm.NewModule(llm.ModuleConfig{APIKey: "test-key", BaseURL: server.URL + "/v1/", DefaultModel: "test-model"}, "test-llm", worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, model, scriptrt.NewRuntime(logger), logger, worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			if tt.legacy {
				env.OnGetVersion("agent-generate-starlark-format-recovery", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			env.RegisterActivityWithOptions(mod.generateCodeActivity, activity.RegisterOptions{Name: "agent/generate_code"})
			var attempts []int32
			env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				attempts = append(attempts, info.Attempt)
			})
			start := env.Now()
			env.ExecuteWorkflow(generationParent(mod))
			err = env.GetWorkflowError()
			if tt.wantError {
				if err == nil || !strings.Contains(err.Error(), "Starlark generation failed after two responses") {
					t.Fatalf("unexpected error: %v", err)
				}
				foundFormatError := false
				for cause := err; cause != nil; cause = errors.Unwrap(cause) {
					if appErr, ok := cause.(*temporal.ApplicationError); ok && appErr.Type() == "StarlarkResponseFormatError" && strings.HasPrefix(appErr.Error(), "Starlark generation failed after two responses") {
						var activityErr *temporal.ActivityError
						var extractionErr *temporal.ApplicationError
						foundFormatError = appErr.NonRetryable() && errors.As(appErr.Unwrap(), &activityErr) && errors.As(activityErr.Unwrap(), &extractionErr) && extractionErr.Type() == "StarlarkResponseFormatError" && extractionErr.NonRetryable()
					}
				}
				if !foundFormatError {
					t.Errorf("format error cause not preserved: %v", err)
				}
				if strings.Contains(err.Error(), "private model prose") {
					t.Fatalf("model reply leaked: %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				var result map[string]string
				if err := env.GetWorkflowResult(&result); err != nil {
					t.Fatal(err)
				}
				if len(result) != 2 || result["starlark_code"] != code || result["reasoning"] != "Reasoning." {
					t.Fatalf("result: %v", result)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if len(requests) != tt.wantCalls {
				t.Fatalf("requests=%d, want %d", len(requests), tt.wantCalls)
			}
			if tt.legacy {
				if len(requests[0]) != 1 || len(requests[1]) != 1 || env.Now().Sub(start) < 5*time.Second {
					t.Fatal("legacy retry behavior changed")
				}
				return
			}
			elapsed := env.Now().Sub(start)
			if tt.providerFailure {
				if elapsed < 5*time.Second || len(attempts) != 3 || attempts[0] != 1 || attempts[1] != 2 || attempts[2] != 1 {
					t.Errorf("provider retry and correction: attempts=%v elapsed=%s", attempts, elapsed)
				}
			} else {
				if elapsed >= 5*time.Second {
					t.Errorf("format failure incurred backoff: %s", elapsed)
				}
				for _, attempt := range attempts {
					if attempt != 1 {
						t.Errorf("format failure retried inside activity: %d", attempt)
					}
				}
			}
			first := requests[0]
			if len(first) != 2 || first[0].Role != "system" || !strings.Contains(first[0].Content, "```starlark") || first[1].Content != "Write a function that prints a marker." {
				t.Fatalf("initial messages: %+v", first)
			}
			if tt.wantCalls > 1 {
				second := requests[len(requests)-1]
				if len(second) != 3 || second[2].Role != "user" || !strings.Contains(second[2].Content, "Code Extraction Failed") || !strings.Contains(second[2].Content, "```starlark") {
					t.Fatalf("correction messages: %+v", second)
				}
			}
		})
	}
}

func TestGenerateStarlarkCancellationWithFormatFailure(t *testing.T) {
	for _, cancelOn := range []int{1, 2} {
		t.Run(fmt.Sprintf("response_%d", cancelOn), func(t *testing.T) {
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntime(logger), logger, worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(mod.generateCodeActivity, activity.RegisterOptions{Name: "agent/generate_code"})
			env.OnActivity("agent/generate_code", mock.Anything, mock.Anything).Return(nil, temporal.NewNonRetryableApplicationError("missing code", "StarlarkResponseFormatError", nil))
			generate := mod.generateCode
			calls := 0
			var cancel workflow.CancelFunc
			mod.generateCode = func(ctx workflow.Context, args generateCodeArgs, options ...temporalutil.ActivityOption) temporalutil.Future[generateCodeResult] {
				calls++
				future := generate(ctx, args, options...)
				// A ready failure and cancellation can be delivered in the same task.
				_, _ = future.Get(ctx)
				if calls == cancelOn {
					cancel()
				}
				return future
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) (map[string]string, error) {
				ctx, cancel = workflow.WithCancel(ctx)
				return generationParent(mod)(ctx)
			})
			if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
				t.Fatalf("cancellation lost to format failure: %v", err)
			}
			if calls != cancelOn {
				t.Fatalf("generation calls=%d, want %d", calls, cancelOn)
			}
		})
	}
}

func TestGenerateStarlarkDoesNotCorrectOtherFailures(t *testing.T) {
	for _, tt := range []struct {
		name    string
		failure error
	}{
		{"cancellation", temporal.NewCanceledError("test cancellation")},
		{"timeout", temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, nil)},
		{"provider rejection", temporal.NewNonRetryableApplicationError("provider rejected request", "ProviderError", nil)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntime(logger), logger, worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(mod.generateCodeActivity, activity.RegisterOptions{Name: "agent/generate_code"})
			env.OnActivity("agent/generate_code", mock.Anything, mock.Anything).Return(func(_ context.Context, args generateCodeArgs) (*generateCodeResult, error) {
				if len(args.Messages) != 2 {
					t.Errorf("unexpected corrective request: %+v", args.Messages)
				}
				return nil, tt.failure
			})
			env.ExecuteWorkflow(generationParent(mod))
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), tt.failure.Error()) {
				t.Fatalf("original failure lost: %v", err)
			}
		})
	}
}
