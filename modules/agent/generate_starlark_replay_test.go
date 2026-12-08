// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"embed"
	"encoding/json"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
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
	for _, name := range []string{"legacy_success", "legacy_failure", "bounded_success", "bounded_failure", "bounded_correction"} {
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
			marker, scheduled := false, 0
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
				}
			}
			wantScheduled := 1
			if bounded && name != "bounded_success" {
				wantScheduled = 2
			}
			if marker != bounded || scheduled != wantScheduled {
				t.Fatalf("fixture: versioned=%t activities=%d", marker, scheduled)
			}
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntime(logger), logger, worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
			replayer := temporalworker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(generationParent(mod), workflow.RegisterOptions{Name: "generation-replay"})
			if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
				t.Fatal(err)
			}
		})
	}
}
