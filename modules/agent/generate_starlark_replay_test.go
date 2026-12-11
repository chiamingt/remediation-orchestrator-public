// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"embed"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// Histories come from a disposable local Temporal server with synthetic replies.
// Legacy histories were captured before the formatting recovery version gate.
//
//go:embed testdata/generation_*.json
var generationReplayHistories embed.FS

func TestGenerateStarlarkSerializedReplay(t *testing.T) {
	for _, name := range []string{"legacy_success", "legacy_failure", "bounded_success", "bounded_failure", "bounded_result_branch"} {
		t.Run(name, func(t *testing.T) {
			data, err := generationReplayHistories.ReadFile("testdata/generation_" + name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
			if err != nil {
				t.Fatal(err)
			}
			bounded := strings.HasPrefix(name, "bounded_")
			marker, scheduled, recovered := false, 0, 0
			legacyRetried, legacyTimedOut := false, false
			for _, event := range history.Events {
				if a := event.GetMarkerRecordedEventAttributes(); a != nil && a.MarkerName == "Version" {
					for _, p := range a.Details["change-id"].GetPayloads() {
						marker = marker || bytes.Contains(p.Data, []byte("agent-generate-starlark-format-recovery"))
					}
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "agent/generate_code" {
					scheduled++
					var args map[string]any
					if decodeErr := json.Unmarshal(a.Input.Payloads[0].Data, &args); decodeErr != nil {
						t.Fatal(decodeErr)
					}
					flag, present := args["fail_on_invalid_format"]
					if bounded && flag != true || !bounded && present {
						t.Fatalf("incorrect activity protocol: %v", args)
					}
					if name == "legacy_failure" && (a.RetryPolicy.GetMaximumAttempts() != 10 || a.RetryPolicy.GetInitialInterval().AsDuration() != 5*time.Second || a.RetryPolicy.GetBackoffCoefficient() != 2 || a.RetryPolicy.GetMaximumInterval().AsDuration() != 15*time.Minute || a.StartToCloseTimeout.AsDuration() != 5*time.Minute || a.ScheduleToCloseTimeout.AsDuration() != 30*time.Minute) {
						t.Fatal("legacy fixture changed the production retry policy or deadline")
					}
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "record-recovery" {
					recovered++
				}
				if a := event.GetActivityTaskStartedEventAttributes(); a != nil && a.Attempt > 1 {
					failure := a.LastFailure
					legacyRetried = failure.GetMessage() == "no starlark code block found in LLM response" && !failure.GetApplicationFailureInfo().GetNonRetryable()
				}
				if a := event.GetActivityTaskFailedEventAttributes(); a != nil {
					// The server stops after attempt nine because the next backoff
					// would exceed ScheduleToCloseTimeout; it retains the last error.
					legacyTimedOut = a.RetryState == enumspb.RETRY_STATE_TIMEOUT && a.Failure.GetMessage() == "no starlark code block found in LLM response" && !a.Failure.GetApplicationFailureInfo().GetNonRetryable()
				}
			}
			wantScheduled := 1
			if marker != bounded || scheduled != wantScheduled {
				t.Fatalf("fixture: versioned=%t activities=%d", marker, scheduled)
			}
			if name == "bounded_result_branch" && recovered != 1 {
				t.Fatalf("use_result fixture has %d recovery activities, want 1", recovered)
			}
			if name == "legacy_failure" && (!legacyRetried || !legacyTimedOut || bytes.Contains(data, []byte("StarlarkResponseFormatError"))) {
				t.Fatal("legacy fixture must exhaust its deadline after retryable missing-fence failures")
			}
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntime(logger), logger, worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
			replayer := temporalworker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(generationParent(mod), workflow.RegisterOptions{Name: "generation-replay"})
			replayer.RegisterWorkflowWithOptions(generationResultBranchParent(mod), workflow.RegisterOptions{Name: "generation-branch-replay"})
			if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// The error text controls a command, making workflow-side error rewriting
// observable to replay. This history also replays with the base implementation.
func generationResultBranchParent(mod *Module) func(workflow.Context) error {
	return func(ctx workflow.Context) error {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		probe := scriptrt.ModuleFunc("probe", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"record": scriptrt.MakeStarFn("Record recovery", nil, nil, func(ctx workflow.Context) error {
					ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
					return workflow.ExecuteActivity(ctx, "record-recovery").Get(ctx, nil)
				}),
			}
		})
		rt := scriptrt.NewRuntimeWithModules(mod.logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod), scriptrt.WithModule("probe", probe)))
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		_, _, err := repl.Execute("def check():\n    result = agent.generate_starlark(\"Write a function that prints a marker.\", maestro={\"use_result\": True})\n    if result.is_err() and \"Starlark generation failed:\" in result.error:\n        probe.record()\n\ncheck()\n")
		return err
	}
}
