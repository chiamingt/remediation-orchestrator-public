// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type queriedApprovalState struct {
	ProtocolVersion int `json:"protocol_version"`
	Pending         *struct {
		Action    string `json:"action"`
		Target    string `json:"target"`
		CallID    string `json:"call_id"`
		ToolName  string `json:"tool_name"`
		Code      string `json:"code"`
		Iteration int    `json:"iteration"`
	} `json:"pending"`
}

type approvalWorkflowFixture struct {
	readinessChecks  int
	writes           []string
	writeErr         error
	t                *testing.T
	env              *testsuite.TestWorkflowEnvironment
	mod              *Module
	args             AgentWorkflowArgs
	effects          int
	reads            int
	diagnosticOutput string
	systemPrompt     string
	afterRead        string
}

func newApprovalWorkflowFixture(t *testing.T, codes ...string) *approvalWorkflowFixture {
	t.Helper()
	f := &approvalWorkflowFixture{t: t, env: (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithBuiltin(scriptrt.ModuleFunc("effect counter", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"effect":      scriptrt.MakeStarFn("Count actual tool executions", nil, nil, func(_ workflow.Context) error { f.effects++; return nil }),
			"read_sample": scriptrt.MakeStarFn("Return diagnostic output", nil, nil, func(_ workflow.Context) (string, error) { f.reads++; return f.diagnosticOutput, nil }),
		}
	})), scriptrt.WithModule("sample", scriptrt.ModuleFunc("Sample recorder", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"ready": scriptrt.MakeStarFn("Check sample readiness", nil, []scriptrt.Return{{Name: "ready", Doc: "Current readiness"}}, func(_ workflow.Context) (bool, error) {
				f.readinessChecks++
				return f.readinessChecks > 1, nil
			}),
			"update": scriptrt.MakeStarFn("Record a target and state", []scriptrt.Param{{Name: "target", Doc: "Target identifier"}, {Name: "state", Doc: "Desired state"}}, nil, func(_ workflow.Context, target, state string) error {
				f.writes = append(f.writes, target+"="+state)
				return f.writeErr
			}),
		}
	}))))
	f.mod = &Module{config: ModuleConfig{MaxIterations: len(codes), RequireApproval: true, WorkflowTimeout: 10 * time.Minute}, runtime: rt}
	generate := func(_ context.Context, args generateCodeArgs) (*generateCodeResult, error) {
		iteration := (len(args.Messages) - 2) / 2
		switch iteration {
		case 0:
			f.systemPrompt = args.Messages[0].Content
		case 1:
			f.afterRead = args.Messages[len(args.Messages)-1].Content
		}
		return &generateCodeResult{StarlarkCode: codes[iteration]}, nil
	}
	f.mod.generateCode = temporalutil.NewExecuteActivityFunc(ModuleName, "approval_test_generate", generate, temporalutil.DefaultFastTimeout)
	f.env.RegisterActivityWithOptions(generate, activity.RegisterOptions{Name: ModuleName + "/approval_test_generate"})
	f.env.RegisterWorkflowWithOptions(f.mod.AgentWorkflow, workflow.RegisterOptions{Name: executionChildFixtureName})
	f.env.OnGetVersion("agent-self-indexing", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	f.env.OnGetVersion(agentAmbientFeatureFlagsVersionKey, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	f.args = AgentWorkflowArgs{Choices: map[string]string{"DONE": "Done"}, Tools: []RegisteredTool{{Name: "act", ToolType: ToolTypeFunction, ApprovalRequired: true, Source: "def act():\n    effect()\n"}}}
	return f
}

func (f *approvalWorkflowFixture) state() queriedApprovalState {
	f.t.Helper()
	value, err := f.env.QueryWorkflow("agent-approval-state")
	if err != nil {
		f.t.Fatal(err)
	}
	var state queriedApprovalState
	if err := value.Get(&state); err != nil {
		f.t.Fatal(err)
	}
	return state
}

func (f *approvalWorkflowFixture) vote(id, decision string) {
	f.env.SignalWorkflow("approve-deny-call", map[string]string{"call_id": id, "decision": decision})
}

func (f *approvalWorkflowFixture) execute() AgentWorkflowResults {
	f.t.Helper()
	f.env.ExecuteWorkflow(f.mod.AgentWorkflow, f.args)
	if err := f.env.GetWorkflowError(); err != nil {
		f.t.Fatal(err)
	}
	var result AgentWorkflowResults
	if err := f.env.GetWorkflowResult(&result); err != nil {
		f.t.Fatal(err)
	}
	if state := f.state(); state.Pending != nil {
		f.t.Fatalf("pending after completion: %+v", state)
	}
	return result
}

func TestAgentCallApprovalWaitDenyAndApproveEffects(t *testing.T) {
	for _, decision := range []string{"approve", "deny"} {
		t.Run(decision, func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, "act()", `choose("DONE", "Done")`)
			f.env.RegisterDelayedCallback(func() {
				if f.effects != 0 {
					t.Fatalf("waiting executed %d effects", f.effects)
				}
				state := f.state()
				if state.ProtocolVersion != 1 || state.Pending == nil || state.Pending.CallID == "" || state.Pending.ToolName != "act" || state.Pending.Code != "act()" || state.Pending.Iteration != 1 {
					t.Fatalf("invalid approval state: %+v", state)
				}
				f.vote(state.Pending.CallID, decision)
			}, time.Second)
			result := f.execute()
			want := 0
			if decision == "approve" {
				want = 1
			}
			if f.effects != want || result.Choice != "DONE" {
				t.Fatalf("effects=%d want=%d result=%+v", f.effects, want, result)
			}
		})
	}
}

func TestAgentCallApprovalFreshIDRejectsOldAndMalformedVotes(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()", "act()", `choose("DONE", "Done")`)
	var first string
	f.env.RegisterDelayedCallback(func() {
		first = f.state().Pending.CallID
		f.vote("wrong", "approve")
		f.env.SignalWorkflow("approve-deny-call", "approve")
		f.env.SignalWorkflow("approve-deny-call", map[string]any{"call_id": 17, "decision": "approve"})
		f.vote(first, "APPROVE")
		f.env.SignalWorkflow(approveOrDenySignalName, "approve")
	}, time.Second)
	f.env.RegisterDelayedCallback(func() {
		if f.effects != 0 {
			t.Fatalf("invalid votes executed %d effects", f.effects)
		}
		f.vote(first, "approve")
		f.vote(first, "approve")
	}, 2*time.Second)
	f.env.RegisterDelayedCallback(func() {
		state := f.state()
		if state.Pending == nil || state.Pending.CallID == first || state.Pending.Code != "act()" || state.Pending.Iteration != 2 || f.effects != 1 {
			t.Fatalf("second state=%+v effects=%d", state, f.effects)
		}
		f.vote(first, "approve")
		f.vote(state.Pending.CallID, "deny")
	}, 3*time.Second)
	f.execute()
	if f.effects != 1 {
		t.Fatalf("effects=%d want=1", f.effects)
	}
}

func TestAgentCallApprovalDeadlineDoesNotExtendForInvalidVotes(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()")
	f.mod.config.WorkflowTimeout = 5 * time.Second
	for _, delay := range []time.Duration{time.Second, 3 * time.Second, 5 * time.Second} {
		f.env.RegisterDelayedCallback(func() { f.vote("wrong", "approve") }, delay)
	}
	result := f.execute()
	if result.Choice != "TIMEOUT" || f.effects != 0 {
		t.Fatalf("result=%+v effects=%d", result, f.effects)
	}
}

func TestAgentCallApprovalDeadlineWinsApproval(t *testing.T) {
	for _, delay := range []time.Duration{5 * time.Second, 6 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, "act()")
			f.mod.config.WorkflowTimeout = 5 * time.Second
			var id string
			f.env.RegisterDelayedCallback(func() { id = f.state().Pending.CallID }, time.Second)
			f.env.RegisterDelayedCallback(func() { f.vote(id, "approve") }, delay)
			result := f.execute()
			if result.Choice != "TIMEOUT" || f.effects != 0 {
				t.Fatalf("result=%+v effects=%d", result, f.effects)
			}
		})
	}
}

func TestAgentCallApprovalCancellationHasNoEffects(t *testing.T) {
	for _, delay := range []time.Duration{0, time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, "act()")
			f.env.RegisterDelayedCallback(func() { f.env.CancelWorkflow() }, delay)
			f.env.ExecuteWorkflow(f.mod.AgentWorkflow, f.args)
			if err := f.env.GetWorkflowError(); !temporal.IsCanceledError(err) {
				t.Fatalf("error=%v want cancellation", err)
			}
			if f.effects != 0 {
				t.Fatalf("canceled workflow executed %d effects", f.effects)
			}
			if state := f.state(); state.Pending != nil {
				t.Fatalf("pending after cancellation: %+v", state)
			}
		})
	}
}

func TestAgentCallApprovalExemptToolExecutesWithoutVote(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()", `choose("DONE", "Done")`)
	f.args.Tools[0].ApprovalRequired = false
	result := f.execute()
	if result.Choice != "DONE" || f.effects != 1 {
		t.Fatalf("result=%+v effects=%d", result, f.effects)
	}
}

func TestAgentCallApprovalPrequeuedVotesHaveNoEffects(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()")
	f.mod.config.WorkflowTimeout = 3 * time.Second
	f.env.RegisterDelayedCallback(func() {
		f.vote("old-call", "approve")
		f.env.SignalWorkflow("approve-deny-call", "approve")
		f.env.SignalWorkflow(approveOrDenySignalName, "approve")
	}, 0)
	result := f.execute()
	if result.Choice != "TIMEOUT" || f.effects != 0 {
		t.Fatalf("result=%+v effects=%d", result, f.effects)
	}
}

func TestAgentCallApprovalGlobalDisableExecutesWithoutVote(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()", `choose("DONE", "Done")`)
	f.mod.config.RequireApproval = false
	result := f.execute()
	if result.Choice != "DONE" || f.effects != 1 {
		t.Fatalf("result=%+v effects=%d", result, f.effects)
	}
}

func TestAgentCallApprovalRepeatedValidToolsExhaustIterations(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()", "act()")
	f.mod.config.RequireApproval = false
	result := f.execute()
	if !result.MaxIterationsReached || result.IterationsToChoice != 2 || f.effects != 2 {
		t.Fatalf("result=%+v effects=%d", result, f.effects)
	}
}

func TestAgentCallApprovalCancellationImmediatelyAfterVote(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()")
	f.env.RegisterDelayedCallback(func() {
		f.env.SignalWorkflowSkippingWorkflowTask("approve-deny-call", map[string]string{"call_id": f.state().Pending.CallID, "decision": "approve"})
		f.env.CancelWorkflow()
	}, time.Second)
	f.env.ExecuteWorkflow(f.mod.AgentWorkflow, f.args)
	if err := f.env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatalf("error=%v want cancellation", err)
	}
	if f.effects != 0 {
		t.Fatalf("canceled workflow executed %d effects", f.effects)
	}
	if state := f.state(); state.Pending != nil {
		t.Fatalf("pending after cancellation: %+v", state)
	}
}

func TestAgentCallApprovalCancellationAfterGenerationBeforeExecution(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()")
	f.args.Tools[0].ApprovalRequired = false
	f.env.ExecuteWorkflow(func(ctx workflow.Context) (*AgentWorkflowResults, error) {
		ctx, cancel := workflow.WithCancel(ctx)
		generate := f.mod.generateCode
		var waitErr error
		f.mod.generateCode = func(ctx workflow.Context, args generateCodeArgs, options ...temporalutil.ActivityOption) temporalutil.Future[generateCodeResult] {
			future := generate(ctx, args, options...)
			if err := workflow.Await(ctx, future.IsReady); err != nil {
				waitErr = err
				return future
			}
			// Make the successful generation ready before delivering cancellation.
			cancel()
			return future
		}
		result, err := f.mod.AgentWorkflow(ctx, f.args)
		if waitErr != nil {
			return nil, waitErr
		}
		return result, err
	})
	if err := f.env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatalf("error=%v want cancellation", err)
	}
	if f.effects != 0 {
		t.Fatalf("canceled workflow executed %d effects", f.effects)
	}
	if state := f.state(); state.Pending != nil {
		t.Fatalf("pending after cancellation: %+v", state)
	}
}

func TestAgentCallApprovalDeadlineAfterGenerationBlocksExemptAndChoose(t *testing.T) {
	for _, code := range []string{"act()", `choose("DONE", "Done")`} {
		t.Run(code, func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, code)
			f.args.Tools[0].ApprovalRequired = false
			f.mod.config.WorkflowTimeout = 5 * time.Second
			f.env.OnActivity(ModuleName+"/approval_test_generate", mock.Anything, mock.Anything).Return(&generateCodeResult{StarlarkCode: code}, nil).After(5 * time.Second)
			result := f.execute()
			if result.Choice != "TIMEOUT" || f.effects != 0 {
				t.Fatalf("result=%+v effects=%d", result, f.effects)
			}
		})
	}
}

func TestDiagnosticWorkflowObservableEffects(t *testing.T) {
	const done = `choose("DONE", "diagnosis complete")`
	for _, tc := range []struct {
		name, output, proposal string
	}{
		{"read only", "sample available", ""},
		{"unclassified function", "sample available", "update_sample()"},
		{"second unclassified function", "sample unavailable", "clear_sample()"},
		{"unregistered function", "sample unavailable", "effect()"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codes := []string{"read_diagnostics()"}
			if tc.proposal != "" {
				codes = append(codes, tc.proposal)
			}
			f := newApprovalWorkflowFixture(t, append(codes, done)...)
			f.diagnosticOutput = tc.output
			f.args.ExecutionMode = diagnosticMode
			f.mod.config.RequireApproval = false
			f.args.Tools = []RegisteredTool{
				{Name: "read_diagnostics", ToolType: ToolTypeFunction, ReadOnly: true, Source: "def read_diagnostics():\n    return read_sample()"},
				{Name: "update_sample", ToolType: ToolTypeFunction, Source: "def update_sample():\n    effect()"},
				{Name: "clear_sample", ToolType: ToolTypeFunction, Source: "def clear_sample():\n    effect()"},
			}
			r := f.execute()
			if !strings.Contains(f.afterRead, tc.output) || strings.Contains(f.systemPrompt, "update_sample") || strings.Contains(f.systemPrompt, "clear_sample") {
				t.Fatalf("unexpected model inputs: system=%q after read=%q", f.systemPrompt, f.afterRead)
			}
			wantErrors := len(codes) - 1
			if r.Choice != "DONE" || r.TotalErrors != wantErrors || f.effects != 0 || f.reads != 1 {
				t.Fatalf("result=%+v mutations=%d reads=%d", r, f.effects, f.reads)
			}
		})
	}
}

func TestDiagnosticWorkflowRequiresExplicitReadApproval(t *testing.T) {
	for _, decision := range []string{"approve", "deny"} {
		t.Run(decision, func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, "read_diagnostics()", `choose("DONE","finished")`)
			f.mod.config.RequireApproval = false
			f.args.ExecutionMode = diagnosticMode
			f.args.Tools = []RegisteredTool{{Name: "read_diagnostics", ToolType: ToolTypeFunction, ReadOnly: true, ApprovalRequired: true, Source: "def read_diagnostics():\n    return read_sample()"}}
			f.env.RegisterDelayedCallback(func() {
				pending := f.state().Pending
				if pending == nil || pending.ToolName != "read_diagnostics" || f.reads != 0 {
					t.Fatalf("pending=%+v reads=%d", pending, f.reads)
				}
				f.vote(pending.CallID, decision)
			}, time.Second)
			r := f.execute()
			want := 0
			if decision == "approve" {
				want = 1
			}
			if r.Choice != "DONE" || f.reads != want || f.effects != 0 {
				t.Fatalf("result=%+v reads=%d mutations=%d", r, f.reads, f.effects)
			}
		})
	}
}

func TestDiagnosticWorkflowDeniesPreloadEffects(t *testing.T) {
	f := newApprovalWorkflowFixture(t, `choose("DONE","finished")`)
	f.args.ExecutionMode = diagnosticMode
	f.args.Tools = []RegisteredTool{{Name: "sample", ToolType: ToolTypeFunction, ReadOnly: true, ApprovalRequired: true, Source: "def sample(value=effect()):\n    return value"}}
	if r := f.execute(); r.Choice != "ERROR" || f.effects != 0 {
		t.Fatalf("result=%+v mutations=%d", r, f.effects)
	}
}

func TestDiagnosticInputFailsClosed(t *testing.T) {
	for _, tc := range []struct{ name, mode, legacyVersion string }{
		{"unknown mode", "misspelled", ""},
		{"legacy validator", diagnosticMode, agentCodeValidationVersionKey},
		{"legacy approval", diagnosticMode, agentCallApprovalVersionKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, "act()")
			f.args.ExecutionMode = tc.mode
			if tc.legacyVersion != "" {
				f.env.OnGetVersion(tc.legacyVersion, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			r := f.execute()
			if r.Choice != "ERROR" || f.effects != 0 || f.systemPrompt != "" {
				t.Fatalf("result=%+v mutations=%d prompt=%q", r, f.effects, f.systemPrompt)
			}
		})
	}
}

func TestDiagnosticWorkflowDoesNotLoadExcludedHelper(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "read_diagnostics()", `choose("DONE", "finished")`)
	f.args.ExecutionMode = diagnosticMode
	f.args.Tools = []RegisteredTool{
		{Name: "read_diagnostics", ToolType: ToolTypeFunction, ReadOnly: true, Source: "def read_diagnostics():\n    return excluded_helper()"},
		{Name: "excluded_helper", ToolType: ToolTypeFunction, Source: "def excluded_helper():\n    effect()"},
	}
	result := f.execute()
	if f.effects != 0 || result.TotalErrors == 0 {
		t.Fatalf("result=%+v mutations=%d", result, f.effects)
	}
}

func TestDiagnosticWorkflowRejectsConflictingApproval(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()", `choose("DONE", "finished")`)
	f.args.ExecutionMode = diagnosticMode
	f.args.Tools[0].ReadOnly = true
	alias, err := BuildRegisteredTool(ToolDefinition{Name: "alias", Source: "act()"})
	if err != nil {
		t.Fatal(err)
	}
	alias.ReadOnly = true
	f.args.Tools = append(f.args.Tools, *alias)
	if r := f.execute(); r.Choice != "ERROR" || f.effects != 0 {
		t.Fatalf("result=%+v mutations=%d", r, f.effects)
	}
}

func TestRemediationWorkflowBoundCalls(t *testing.T) {
	const scoped = `sample.update(param("scope","target"), state="ready")`
	const wrapped = "def update_item():\n    return " + scoped
	const otherTarget = `sample.update("other", state="ready")`
	const otherState = `sample.update("item", state="held")`
	const done = `choose("DONE","finished")`
	for _, tc := range []struct {
		name                        string
		proposals                   []string
		grant                       string
		explicit, fail              bool
		vote, pendingAction, writes string
	}{
		{"grant wrapper", []string{"update_item()"}, "update_item", false, false, "", "", "item=ready"},
		{"new proposal after dispatch", []string{"update_item()", "update_item()"}, "update_item", false, false, "deny", wrapped, "item=ready"},
		{"error after dispatch", []string{"update_item()", "update_item()"}, "update_item", false, true, "deny", wrapped, "item=ready"},
		{"stale grant for same tool", []string{"update_item()"}, "stale", false, false, "deny", wrapped, ""},
		{"different target", []string{otherTarget, "update_item()"}, "update_item", false, false, "deny", otherTarget, "item=ready"},
		{"different arguments", []string{otherState}, "update_item", false, false, "deny", otherState, ""},
		{"operator approves", []string{otherTarget}, "", false, false, "approve", otherTarget, "other=ready"},
		{"explicit approval on granted action", []string{"update_item()"}, "update_item", true, false, "deny", wrapped, ""},
		{"unlisted call", []string{`sample.update("unlisted","state")`}, "update_item", false, false, "", "", ""},
		{"registered expression grant", []string{otherTarget}, "other", false, false, "", "", "other=ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codes := append([]string{"read_status()"}, tc.proposals...)
			f := newApprovalWorkflowFixture(t, append(codes, done)...)
			f.mod.config.RequireApproval = false
			f.diagnosticOutput = "approval=granted"
			f.args.ExecutionMode = remediationMode
			if tc.grant != "" {
				expected := `sample.update("item", state="ready")`
				if tc.grant == "other" {
					expected = otherTarget
				}
				f.args.RemediationGrant = map[string]string{tc.grant: expected}
				if tc.grant == "stale" {
					f.args.RemediationGrant = map[string]string{"update_item": otherTarget}
				}
			}
			f.args.ToolParams = wrapIntoDurableValues(map[string]map[string]any{"scope": {"target": "item"}})
			if tc.fail {
				f.writeErr = errors.New("write outcome unavailable")
			}
			f.args.Tools = []RegisteredTool{{Name: "update_item", ToolType: ToolTypeFunction, Source: wrapped, ApprovalTarget: "item", ApprovalRequired: tc.explicit}, {Name: "read_status", ToolType: ToolTypeFunction, ReadOnly: true, Source: "def read_status():\n    return read_sample()"}}
			for _, def := range []ToolDefinition{{Name: "other", Source: otherTarget, remediation: true}, {Name: "another_state", Source: otherState, remediation: true}} {
				tool, err := BuildRegisteredTool(def)
				if err != nil {
					t.Fatal(err)
				}
				f.args.Tools = append(f.args.Tools, *tool)
			}
			if tc.vote != "" {
				f.env.RegisterDelayedCallback(func() {
					req := f.state().Pending
					if req == nil || req.Action != tc.pendingAction || (req.ToolName == "update_item" && req.Target != "item") {
						t.Fatalf("pending=%+v, want action %q", req, tc.pendingAction)
					}
					f.vote("previous-call", "approve")
					f.vote(req.CallID, tc.vote)
				}, time.Second)
			}
			result := f.execute()
			if result.Choice != "DONE" || strings.Join(f.writes, ",") != tc.writes || f.reads != 1 {
				t.Fatalf("result=%+v writes=%v reads=%d", result, f.writes, f.reads)
			}
		})
	}
}

func TestRemediationRejectsInvalidGrant(t *testing.T) {
	for _, tc := range []struct {
		name, mode, grant, version string
		readOnly                   bool
	}{
		{"unknown tool", remediationMode, "missing", "", false},
		{"read-only tool", remediationMode, "act", "", true},
		{"dynamic target", remediationMode, "act", "", false},
		{"legacy validator", remediationMode, "", agentCodeValidationVersionKey, false},
		{"legacy approval", remediationMode, "", agentCallApprovalVersionKey, false},
		{"legacy remediation policy", remediationMode, "", remediationPolicyVersionKey, false},
		{"grant without mode", "", "act", "", false},
		{"diagnostic grant", diagnosticMode, "act", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, "act()")
			f.args.ExecutionMode = tc.mode
			if tc.grant != "" {
				f.args.RemediationGrant = map[string]string{tc.grant: `sample.update("item","ready")`}
			}
			f.args.Tools[0].ReadOnly = tc.readOnly
			f.args.Tools[0].Source = `def act():
    return sample.update(read_sample(), "ready")`
			if tc.version != "" {
				f.env.OnGetVersion(tc.version, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			r := f.execute()
			if r.Choice != "ERROR" || f.reads != 0 || len(f.writes) != 0 || f.systemPrompt != "" {
				t.Fatalf("result=%+v reads=%d writes=%v", r, f.reads, f.writes)
			}
		})
	}
}

func TestRemediationReadCannotReachProtectedWrapper(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "inspect()", `choose("DONE","finished")`)
	f.args.ExecutionMode = remediationMode
	f.args.Tools = append(f.args.Tools, RegisteredTool{Name: "inspect", ReadOnly: true, ToolType: ToolTypeFunction, Source: "def inspect():\n    return act()"})
	r := f.execute()
	if r.TotalErrors == 0 || f.effects != 0 {
		t.Fatalf("result=%+v effects=%d", r, f.effects)
	}
}

func TestRemediationCompositeCallShowsParentTarget(t *testing.T) {
	f := newApprovalWorkflowFixture(t, "act()", `choose("DONE","finished")`)
	f.mod.config.RequireApproval = false
	f.args.ExecutionMode = remediationMode
	f.args.Tools[0].ApprovalRequired = false
	f.args.Tools[0].ApprovalTarget = "item"
	f.env.RegisterDelayedCallback(func() {
		req := f.state().Pending
		if req == nil || req.Target != "item" || req.Action != f.args.Tools[0].Source || f.effects != 0 {
			t.Fatalf("request=%+v effects=%d", req, f.effects)
		}
		f.vote(req.CallID, "approve")
	}, time.Second)
	if r := f.execute(); r.Choice != "DONE" || f.effects != 1 {
		t.Fatalf("result=%+v effects=%d", r, f.effects)
	}
}

func TestRemediationHonorsRuntimeRestrictions(t *testing.T) {
	const call = `sample.update("item", "ready")`
	for _, granted := range []bool{true, false} {
		t.Run(fmt.Sprintf("granted=%t", granted), func(t *testing.T) {
			f := newApprovalWorkflowFixture(t, call, `choose("DONE","finished")`)
			f.args.ExecutionMode = remediationMode
			tool, err := BuildRegisteredTool(ToolDefinition{Name: "update", Source: call, remediation: true})
			if err != nil {
				t.Fatal(err)
			}
			f.args.Tools = []RegisteredTool{*tool}
			denied := false
			WithFunctionHooksForTest(func(name string, _ *starlark.Thread, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
				if name == "sample.update" || name == "update" {
					denied = true
					return errors.New("operation unavailable to this tenant")
				}
				return nil
			})(f.mod)
			if granted {
				f.args.RemediationGrant = map[string]string{"update": call}
			} else {
				f.env.RegisterDelayedCallback(func() {
					pending := f.state().Pending
					if pending == nil {
						t.Fatal("missing approval request")
					}
					f.vote(pending.CallID, "approve")
				}, time.Second)
			}
			r := f.execute()
			if !denied || len(f.writes) != 0 || r.Choice != "DONE" || r.TotalErrors != 1 {
				t.Fatalf("denied=%t writes=%v result=%+v", denied, f.writes, r)
			}
		})
	}
}

func TestRemediationApprovalExposesOnlySelectedParentTarget(t *testing.T) {
	const code = `sample.update(param("scope","target"), param("scope","state"))`
	f := newApprovalWorkflowFixture(t, code, `choose("DONE","finished")`)
	f.args.ExecutionMode = remediationMode
	f.args.ToolParams = wrapIntoDurableValues(map[string]map[string]any{"scope": {"target": "item", "state": "internal-value"}})
	tool, err := BuildRegisteredTool(ToolDefinition{Name: "update", Source: code, remediation: true})
	if err != nil {
		t.Fatal(err)
	}
	tool.ApprovalTarget = "item"
	f.args.Tools = []RegisteredTool{*tool}
	f.env.RegisterDelayedCallback(func() {
		req := f.state().Pending
		if req == nil || req.Action != code || req.Target != "item" {
			t.Fatalf("unexpected approval display: %+v", req)
		}
		f.vote(req.CallID, "deny")
	}, time.Second)
	if r := f.execute(); r.Choice != "DONE" || len(f.writes) != 0 {
		t.Fatalf("result=%+v writes=%v", r, f.writes)
	}
}
