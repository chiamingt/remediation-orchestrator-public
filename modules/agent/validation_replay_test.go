// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"embed"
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
// harmless JSON calls, and no-op index activities. Executions selected version 1
// without overrides.
// The resumed history straddles a real worker restart; its prefix covers pending approval.
// Worker identities, build IDs, and sticky-queue routing metadata are anonymized.
//
//go:embed testdata/validation_v1_*.json
var validationReplayHistories embed.FS

func TestAgentValidationSerializedReplay(t *testing.T) {
	for _, name := range []string{"v1_nested", "v1_resumed"} {
		t.Run(name, func(t *testing.T) {
			data, err := validationReplayHistories.ReadFile("testdata/validation_" + name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
			if err != nil {
				t.Fatal(err)
			}
			dc := converter.GetDefaultDataConverter()
			markers, signalIndex := 0, -1
			generated := false
			for i, event := range history.Events {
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
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == ModuleName+"/generate_code" {
					generated = true
				}
				if event.GetWorkflowExecutionSignaledEventAttributes() != nil {
					signalIndex = i
				}
			}
			if !generated || markers != 1 {
				t.Fatalf("fixture generated=%v markers=%d; want one validation marker", generated, markers)
			}
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules()), logger, internalworker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			replay := func(t *testing.T) {
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(mod.AgentWorkflow, workflow.RegisterOptions{Name: AgentWorkflowName})
				if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
					t.Fatalf("validation history replay diverged: %v", err)
				}
			}
			t.Run("completed", replay)
			if name == "v1_resumed" {
				if signalIndex < 0 {
					t.Fatal("resumed history lacks approval signal")
				}
				history.Events = history.Events[:signalIndex]
				t.Run("pending", replay)
			}
		})
	}
}
