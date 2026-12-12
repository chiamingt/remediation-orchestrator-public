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
		wantCode        string
		wantReasoning   string
		wantCalls       int
		wantError       bool
		legacy          bool
		providerFailure bool
	}{
		{name: "valid first response", replies: []string{valid}, wantCalls: 1},
		{name: "malformed response is not corrected", replies: []string{"private model prose", valid}, wantCalls: 1, wantError: true},
		{name: "missing fences", replies: []string{"private model prose"}, wantCalls: 1, wantError: true},
		{name: "unlabeled fences", replies: []string{"```\nprint(1)\n```"}, wantCalls: 1, wantError: true},
		{name: "empty fences", replies: []string{"```starlark\n```"}, wantCalls: 1, wantError: true},
		{name: "whitespace fences", replies: []string{"```starlark\n  \t\n```"}, wantCalls: 1, wantError: true},
		{name: "truncated fence", replies: []string{"```starlark\ndef run():"}, wantCalls: 1, wantError: true},
		{name: "invalid fence label", replies: []string{"```starlarkish\nprint(1)\n```"}, wantCalls: 1, wantError: true},
		{name: "closing fence not on its own line", replies: []string{"```starlark\nprint(1)\n```suffix"}, wantCalls: 1, wantError: true},
		{name: "closed block with trailing prose", replies: []string{"```starlark\n" + code + "\n```\nReasoning."}, wantCalls: 1},
		{name: "shorter closing fence", replies: []string{"````starlark\nprint(1)\n```"}, wantCalls: 1, wantError: true},
		{name: "different closing marker", replies: []string{"~~~starlark\nprint(1)\n```"}, wantCalls: 1, wantError: true},
		{name: "indented fence", replies: []string{"  ```starlark\n  " + code + "\n  ````\nReasoning."}, wantCalls: 1},
		{name: "longer closing fence", replies: []string{"Reasoning.\n```starlark\n" + code + "\n````"}, wantCalls: 1},
		{name: "longer labeled fence", replies: []string{"````starlark\n" + code + "\n`````\nReasoning."}, wantCalls: 1},
		{name: "tilde fence", replies: []string{"~~~starlark\n" + code + "\n~~~~\nReasoning."}, wantCalls: 1},
		{name: "fence-like content", replies: []string{"Reasoning.\n```starlark\ntext = \"\"\"\n```suffix\n\"\"\"\n" + code + "\n```"}, wantCalls: 1, wantCode: "text = \"\"\"\n```suffix\n\"\"\"\n" + code},
		{name: "unlabeled outer fence", replies: []string{"```\n```starlark\nprint(1)\n```"}, wantCalls: 1, wantError: true},
		{name: "skip other language block", replies: []string{"```python\npass\n```\n```starlark\n" + code + "\n```\nReasoning."}, wantCalls: 1, wantReasoning: "```python\npass\n```\nReasoning."},
		{name: "legacy activity retries", replies: []string{"no code", valid}, wantCalls: 2, legacy: true},
		{name: "provider retry then success", replies: []string{"", valid}, wantCalls: 2, providerFailure: true},
		{name: "provider retry then malformed response", replies: []string{"", "private model prose", valid}, wantCalls: 2, providerFailure: true, wantError: true},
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
				if err == nil || !strings.Contains(err.Error(), "Starlark generation failed: expected a non-empty fenced code block labeled starlark.") {
					t.Fatalf("unexpected error: %v", err)
				}
				var activityErr *temporal.ActivityError
				if !errors.As(err, &activityErr) {
					t.Fatalf("missing recorded activity failure: %v", err)
				}
				formatErr, ok := activityErr.Unwrap().(*temporal.ApplicationError)
				if !ok || !formatErr.NonRetryable() || formatErr.Type() != "StarlarkResponseFormatError" || !strings.HasPrefix(formatErr.Error(), "Starlark generation failed:") {
					t.Errorf("recorded activity failure was rewritten: %v", err)
				}
				for cause := err; cause != nil && cause != activityErr; cause = errors.Unwrap(cause) {
					if app, ok := cause.(*temporal.ApplicationError); ok && app.Type() == "StarlarkResponseFormatError" {
						t.Fatal("workflow added a format error outside the recorded activity failure")
					}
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
				wantCode, wantReasoning := tt.wantCode, tt.wantReasoning
				if wantCode == "" {
					wantCode = code
				}
				if wantReasoning == "" {
					wantReasoning = "Reasoning."
				}
				if len(result) != 2 || result["starlark_code"] != wantCode || result["reasoning"] != wantReasoning {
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
				if elapsed < 5*time.Second || len(attempts) != 2 || attempts[0] != 1 || attempts[1] != 2 {
					t.Errorf("provider retry: attempts=%v elapsed=%s", attempts, elapsed)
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
			for _, request := range requests {
				if len(request) != 2 || request[0] != first[0] || request[1] != first[1] {
					t.Fatalf("unexpected corrective request: %+v", request)
				}
			}
		})
	}
}

func TestGenerateStarlarkCancellationWithFormatFailure(t *testing.T) {
	logger := slogt.New(t)
	mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntime(logger), logger, worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
	if err != nil {
		t.Fatal(err)
	}
	mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(mod.generateCodeActivity, activity.RegisterOptions{Name: "agent/generate_code"})
	env.OnActivity("agent/generate_code", mock.Anything, mock.Anything).Return(nil, temporal.NewNonRetryableApplicationError("missing code", "StarlarkResponseFormatError", nil)).Once()
	generate := mod.generateCode
	var cancel workflow.CancelFunc
	mod.generateCode = func(ctx workflow.Context, args generateCodeArgs, options ...temporalutil.ActivityOption) temporalutil.Future[generateCodeResult] {
		future := generate(ctx, args, options...)
		// A ready failure and cancellation can be delivered in the same task.
		_, _ = future.Get(ctx)
		cancel()
		return future
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) (map[string]string, error) {
		ctx, cancel = workflow.WithCancel(ctx)
		return generationParent(mod)(ctx)
	})
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatalf("cancellation lost to format failure: %v", err)
	}
	env.AssertExpectations(t)
}

func TestGenerateStarlarkPropagatesOtherFailures(t *testing.T) {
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
			}).Once()
			env.ExecuteWorkflow(generationParent(mod))
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), tt.failure.Error()) {
				t.Fatalf("original failure lost: %v", err)
			}
			env.AssertExpectations(t)
		})
	}
}
