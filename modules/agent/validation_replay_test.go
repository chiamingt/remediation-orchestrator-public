// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"embed"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	internalworker "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// Captured on a disposable local Temporal server with synthetic model replies,
// harmless JSON calls, and no-op index activities. Legacy executions predate the
// validation gate. The v1 executions selected the new version without overrides.
// Pending/resumed pairs straddle a real worker stop/start and approval signal.
// Worker identities, build IDs, and sticky-queue routing metadata are anonymized.
//
//go:embed testdata/validation_*.json
var validationReplayHistories embed.FS

func TestAgentValidationSerializedReplay(t *testing.T) {
	for _, era := range []string{"legacy", "v1"} {
		for _, scenario := range []struct {
			name, code string
			pending    bool
		}{
			{"nested", `act(json.decode("invalid"))`, false},
			{"qualified", `json.encode({"probe":"ok"})`, false},
			{"pending", "act()", true},
			{"resumed", "act()", false},
		} {
			t.Run(era+"/"+scenario.name, func(t *testing.T) {
				data, err := validationReplayHistories.ReadFile("testdata/validation_" + era + "_" + scenario.name + ".json")
				if err != nil {
					t.Fatal(err)
				}
				history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
				if err != nil {
					t.Fatal(err)
				}
				dc := converter.GetDefaultDataConverter()
				markers, tools, signals := 0, 0, 0
				completed, generated, feedback := false, false, false
				var result AgentWorkflowResults
				for _, event := range history.Events {
					if a := event.GetMarkerRecordedEventAttributes(); a != nil && a.MarkerName == "Version" {
						var change string
						if decodeErr := dc.FromPayloads(a.Details["change-id"], &change); decodeErr != nil {
							t.Fatal(decodeErr)
						}
						if change == agentCodeValidationVersionKey {
							var version workflow.Version
							if decodeErr := dc.FromPayloads(a.Details["version"], &version); decodeErr != nil {
								t.Fatal(decodeErr)
							}
							if version != 1 || generated {
								t.Fatalf("validation version=%d generated=%v; want version 1 before generation", version, generated)
							}
							markers++
						}
					}
					if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
						switch a.ActivityType.Name {
						case ModuleName + "/generate_code":
							generated = true
						case ModuleName + "/index_tool_call":
							var input indexToolCallArgs
							if decodeErr := dc.FromPayloads(a.Input, &input); decodeErr != nil {
								t.Fatal(decodeErr)
							}
							if input.ToolName != "choose" {
								if input.ToolInput == nil || *input.ToolInput != scenario.code {
									t.Fatalf("unexpected executed tool: %+v", input)
								}
								tools++
							}
						case ModuleName + "/index_message":
							var input indexMessageArgs
							if decodeErr := dc.FromPayloads(a.Input, &input); decodeErr != nil {
								t.Fatal(decodeErr)
							}
							if input.Role == "user" && (strings.Contains(input.Content, "without arguments") || strings.Contains(input.Content, "bare tool name")) {
								feedback = true
							}
						}
					}
					if event.GetWorkflowExecutionSignaledEventAttributes() != nil {
						signals++
					}
					if a := event.GetWorkflowExecutionCompletedEventAttributes(); a != nil {
						completed = true
						if decodeErr := dc.FromPayloads(a.Result, &result); decodeErr != nil {
							t.Fatal(decodeErr)
						}
					}
				}
				rejected := era == "v1" && (scenario.name == "nested" || scenario.name == "qualified")
				wantMarkers, wantTools, wantSignals, wantErrors := 0, 0, 0, 0
				if era == "v1" {
					wantMarkers = 1
				}
				if !rejected && !scenario.pending {
					wantTools = 1
				}
				if scenario.name == "resumed" {
					wantSignals = 1
				}
				if rejected || scenario.name == "nested" {
					wantErrors = 1
				}
				if !generated || markers != wantMarkers || tools != wantTools || signals != wantSignals || completed == scenario.pending || feedback != rejected {
					t.Fatalf("fixture generated=%v markers=%d tools=%d signals=%d completed=%v feedback=%v", generated, markers, tools, signals, completed, feedback)
				}
				if completed && (result.Choice != "DONE" || result.TotalErrors != wantErrors) {
					t.Fatalf("recorded result=%+v, want DONE with %d errors", result, wantErrors)
				}
				logger := slogt.New(t)
				mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules()), logger, internalworker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
				if err != nil {
					t.Fatal(err)
				}
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(mod.AgentWorkflow, workflow.RegisterOptions{Name: AgentWorkflowName})
				if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
					t.Fatalf("validation history replay diverged: %v", err)
				}
			})
		}
	}
}
