// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	executionParentFixtureName = "agent-execution-parent-fixture"
	executionChildFixtureName  = "agent-execution-child-fixture"
)

func newExecutionResultParent(t *testing.T) func(workflow.Context) (string, error) {
	t.Helper()
	logger := slogt.New(t)
	mod := &Module{config: ModuleConfig{WorkflowTimeout: time.Second}, logger: logger, tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle), agentWorkflowName: executionChildFixtureName}
	mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
	return func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		repl := scriptrt.NewREPLSession(mod.runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
		value, _, err := repl.Execute(`agent.execute("test outcome", choices={"DONE": "Done"}, tools=[], tool_params={}).choice`)
		if err != nil {
			return "", err
		}
		choice, ok := value.(starlark.String)
		if !ok {
			return "", fmt.Errorf("unexpected result type %T", value)
		}
		// Different follow-up commands expose outcome changes during serialized replay.
		actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
		if err := workflow.ExecuteActivity(actCtx, "record_agent_"+strings.ToLower(string(choice))).Get(ctx, nil); err != nil {
			return "", err
		}
		return string(choice), nil
	}
}

// Exercise the public Starlark binding and the serialized parent-to-child contract.
func TestDiagnosticExecuteBuildsReviewedToolSet(t *testing.T) {
	logger := slogt.New(t)
	mod := &Module{config: ModuleConfig{WorkflowTimeout: time.Minute}, logger: logger, tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle), agentWorkflowName: executionChildFixtureName}
	mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(func(_ workflow.Context, args AgentWorkflowArgs) (*AgentWorkflowResults, error) {
		if args.ExecutionMode != diagnosticMode || len(args.Tools) != 2 {
			return nil, fmt.Errorf("unexpected mode %q and %d tools", args.ExecutionMode, len(args.Tools))
		}
		for _, tool := range args.Tools {
			if !tool.ReadOnly || !tool.ApprovalRequired || (tool.Name != "sample" && tool.Name != "status") {
				return nil, fmt.Errorf("unexpected diagnostic tool %q", tool.Name)
			}
		}
		return &AgentWorkflowResults{Choice: "DONE"}, nil
	}, workflow.RegisterOptions{Name: executionChildFixtureName})
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		repl := scriptrt.NewREPLSession(mod.runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
		if _, _, err := repl.Execute(`def sample():
    """Read the sample."""
    return 1`); err != nil {
			return "", err
		}
		value, _, err := repl.Execute(`agent.execute("inspect", {"DONE": "Done"}, [
    "unavailable_mutator",
    {"tool": sample, "read_only": True, "approval_required": True},
    {"tool": "status", "source": "sample()", "read_only": True, "approval_required": True},
], {}, execution_mode="diagnostic").choice`)
		if err != nil {
			return "", err
		}
		return string(value.(starlark.String)), nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var choice string
	if err := env.GetWorkflowResult(&choice); err != nil || choice != "DONE" {
		t.Fatalf("choice=%q err=%v", choice, err)
	}
}

// Exercise the public Starlark API, child serialization, trusted preflight and
// actual dispatch together. The blocked first attempt leaves the second attempt authorized.
func TestRemediationExecuteGuardedRetry(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "update_item()", "update_item()", `choose("DONE","finished")`)
	f.mod.config.RequireApproval = false
	f.mod.tenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeSingle)
	f.mod.agentWorkflowName = executionChildFixtureName
	parentRT := f.mod.runtime
	parentRT.LoadModules(scriptrt.NewModules(scriptrt.WithModule(ModuleName, f.mod)))
	f.env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		repl := scriptrt.NewREPLSession(parentRT, nil, scriptrt.WithTemporalThreadModifier(ctx))
		if _, _, err := repl.Execute(`def safe():
    """Check readiness."""
    return sample.ready()
def update_item():
    """Update the parent-selected item."""
    return sample.update(param("scope","target"),state="ready")`); err != nil {
			return "", err
		}
		v, _, err := repl.Execute(`agent.execute("update sample",{"DONE":"finished"},[
            {"tool":safe,"read_only":True},
            {"tool":update_item,"precondition":"safe","approval_target_param":["scope","target"]},
        ], {"scope":{"target":"item"}},execution_mode="remediation",
        remediation_grant={"update_item":'sample.update("item", state="ready")'}).choice`)
		if err != nil {
			return "", err
		}
		return string(v.(starlark.String)), nil
	})
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var choice string
	if err := f.env.GetWorkflowResult(&choice); err != nil {
		t.Fatal(err)
	}
	if choice != "DONE" || f.readinessChecks != 2 || strings.Join(f.writes, ",") != "item=ready" {
		t.Fatalf("choice=%s checks=%d writes=%v", choice, f.readinessChecks, f.writes)
	}
}

func executionResultChild(ctx workflow.Context, _ AgentWorkflowArgs) (*AgentWorkflowResults, error) {
	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return nil, err
	}
	return &AgentWorkflowResults{Choice: "DONE"}, nil
}

func TestAgentExecuteChildOutcomes(t *testing.T) {
	activityTimeout := temporal.GetDefaultFailureConverter().FailureToError(&failurepb.Failure{
		Message:     "activity failed",
		FailureInfo: &failurepb.Failure_ActivityFailureInfo{ActivityFailureInfo: &failurepb.ActivityFailureInfo{ActivityType: &commonpb.ActivityType{Name: "sample"}}},
		Cause:       &failurepb.Failure{Message: "activity timed out", FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{TimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE}}},
	})
	for _, test := range []struct {
		name   string
		result *AgentWorkflowResults
		err    error
		legacy bool
		want   string
	}{
		{name: "hard execution timeout", err: temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil), want: "TIMEOUT"},
		{name: "legacy hard timeout retains error", err: temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil), legacy: true, want: "ERROR"},
		{name: "activity timeout retains error", err: activityTimeout, want: "ERROR"},
		{name: "heartbeat timeout retains error", err: temporal.NewHeartbeatTimeoutError(), want: "ERROR"},
		{name: "child cancellation retains error", err: temporal.NewCanceledError(), want: "ERROR"},
		{name: "application failure retains error", err: temporal.NewNonRetryableApplicationError("failed", "failure", nil), want: "ERROR"},
		{name: "successful result passes through", result: &AgentWorkflowResults{Choice: "DONE"}, want: "DONE"},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			parent := newExecutionResultParent(t)
			env.RegisterWorkflowWithOptions(parent, workflow.RegisterOptions{Name: executionParentFixtureName})
			env.RegisterWorkflowWithOptions(executionResultChild, workflow.RegisterOptions{Name: executionChildFixtureName})
			if test.legacy {
				env.OnGetVersion(agentExecuteTimeoutResultVersionKey, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			env.OnWorkflow(executionChildFixtureName, mock.Anything, mock.Anything).Return(test.result, test.err).Once()
			recorded := make(map[string]int)
			for _, choice := range []string{"ERROR", "TIMEOUT", "DONE"} {
				name := "record_agent_" + strings.ToLower(choice)
				env.RegisterActivityWithOptions(func(context.Context) error { recorded[name]++; return nil }, activity.RegisterOptions{Name: name})
			}
			env.ExecuteWorkflow(executionParentFixtureName)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var choice string
			if err := env.GetWorkflowResult(&choice); err != nil {
				t.Fatal(err)
			}
			if choice != test.want {
				t.Fatalf("choice=%q want=%q", choice, test.want)
			}
			if recorded["record_agent_"+strings.ToLower(test.want)] != 1 || len(recorded) != 1 {
				t.Fatalf("follow-up activities=%v", recorded)
			}
			env.AssertExpectations(t)
		})
	}
}

// These real local histories use a synthetic sleeping child, not an LLM.
// Worker identities and sticky-queue routing metadata are anonymized.
//
//go:embed testdata/execution_timeout_*.json
var executionTimeoutHistories embed.FS

func TestAgentExecuteTimeoutSerializedReplay(t *testing.T) {
	for _, test := range []struct {
		name      string
		choice    string
		versioned bool
	}{
		{name: "legacy", choice: "ERROR"},
		{name: "v1", choice: "TIMEOUT", versioned: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			data, err := executionTimeoutHistories.ReadFile("testdata/execution_timeout_" + test.name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
			if err != nil {
				t.Fatal(err)
			}
			timeoutEvents, followUps := 0, 0
			versioned := false
			var recordedChoice string
			for _, event := range history.Events {
				if event.GetChildWorkflowExecutionTimedOutEventAttributes() != nil {
					timeoutEvents++
				}
				if marker := event.GetMarkerRecordedEventAttributes(); marker != nil && marker.MarkerName == "Version" {
					if details := marker.Details["change-id"]; details != nil {
						for _, payload := range details.Payloads {
							if bytes.Contains(payload.Data, []byte(agentExecuteTimeoutResultVersionKey)) {
								versioned = true
							}
						}
					}
				}
				if scheduled := event.GetActivityTaskScheduledEventAttributes(); scheduled != nil {
					followUps++
					if want := "record_agent_" + strings.ToLower(test.choice); scheduled.ActivityType.Name != want {
						t.Fatalf("follow-up=%s want=%s", scheduled.ActivityType.Name, want)
					}
				}
				if completed := event.GetWorkflowExecutionCompletedEventAttributes(); completed != nil && completed.Result != nil {
					if err := json.Unmarshal(completed.Result.Payloads[0].Data, &recordedChoice); err != nil {
						t.Fatal(err)
					}
				}
			}
			if timeoutEvents != 1 || followUps != 1 || recordedChoice != test.choice || versioned != test.versioned {
				t.Fatalf("fixture timeout=%d followups=%d choice=%s versioned=%t", timeoutEvents, followUps, recordedChoice, versioned)
			}
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(newExecutionResultParent(t), workflow.RegisterOptions{Name: executionParentFixtureName})
			if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
				t.Fatalf("parent replay diverged: %v", err)
			}
		})
	}
}
