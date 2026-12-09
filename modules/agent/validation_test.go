// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"log/slog"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestAgentCodeValidationGrammar(t *testing.T) {
	function, err := BuildRegisteredTool(ToolDefinition{Name: "act", Source: "def act():\n    \"\"\"Return a marker.\"\"\"\n    return 1\n"})
	if err != nil {
		t.Fatal(err)
	}
	expression, err := BuildRegisteredTool(ToolDefinition{Name: "inspect", Source: `probe.touch(param("input", "value"))`})
	if err != nil {
		t.Fatal(err)
	}
	registry := map[string]*RegisteredTool{"act": function, "inspect": expression}
	choices := map[string]string{"DONE": "Done"}
	for _, tc := range []struct {
		name, code string
		valid      bool
		command    string
		expression bool
	}{
		{"function", "act()", true, "act", false},
		{"parentheses", " ((act)) ( ) ", true, "act", false},
		{"outer parentheses", "(act())", true, "act", false},
		{"expression", `probe.touch(param("input", "value"))`, true, "inspect", true},
		{"expression whitespace", `probe.touch( param( "input", "value" ) )`, true, "inspect", true},
		{"positional choice", `choose("DONE", "done")`, true, "choose", false},
		{"keyword choice", `choose(description="done", choice="DONE")`, true, "choose", false},
		{"mixed choice", `choose("DONE", description="done")`, true, "choose", false},
		{"parenthesized choice", `((choose))(("DONE"), ("done"))`, true, "choose", false},
		{"nested call", "act(probe.touch())", false, "", false},
		{"qualified call", "probe.act()", false, "", false},
		{"qualified choice", `probe.choose("DONE", "done")`, false, "", false},
		{"literal argument", "act(1)", false, "", false},
		{"keyword argument", "act(value=1)", false, "", false},
		{"star arguments", "act(*[])", false, "", false},
		{"keyword expansion", "act(**{})", false, "", false},
		{"computed callee", "[act][0]()", false, "", false},
		{"conditional callee", "(act if True else probe.touch)()", false, "", false},
		{"expression alias", "inspect()", false, "", false},
		{"altered expression", `probe.touch(param("input", "other"))`, false, "", false},
		{"unlisted call", "probe.touch()", false, "", false},
		{"multiple statements", "act(); act()", false, "", false},
		{"unknown choice", `choose("BAD", "done")`, false, "", false},
		{"unknown keyword choice", `choose(choice="BAD", description="done")`, false, "", false},
		{"choice call argument", `choose("DONE", probe.touch())`, false, "", false},
		{"choice computed string", `choose("DO" + "NE", "done")`, false, "", false},
		{"choice non-string", `choose("DONE", 1)`, false, "", false},
		{"choice bytes", `choose(b"DONE", "done")`, false, "", false},
		{"description bytes", `choose("DONE", b"done")`, false, "", false},
		{"choice duplicate", `choose("DONE", choice="DONE", description="done")`, false, "", false},
		{"choice duplicate keyword", `choose(choice="DONE", choice="DONE", description="done")`, false, "", false},
		{"choice unknown argument", `choose("DONE", reason="done")`, false, "", false},
		{"choice missing", `choose("DONE")`, false, "", false},
		{"choice extra", `choose("DONE", "done", "extra")`, false, "", false},
		{"choice expansion", `choose(*["DONE", "done"])`, false, "", false},
		{"choice keyword expansion", `choose(**{"choice":"DONE", "description":"done"})`, false, "", false},
		{"choice positional after keyword", `choose(choice="DONE", "done")`, false, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ValidateAgentCode(tc.code, []string{"act", "inspect"}, registry, choices)
			if !tc.valid {
				if err == nil {
					t.Fatalf("accepted %s: %+v", tc.code, got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.Command != tc.command || got.IsExpression != tc.expression || got.IsChooseCall != (tc.command == "choose") {
				t.Fatalf("result=%+v", got)
			}
			if tc.expression && got.Expression != expression.Source {
				t.Fatalf("execution source=%q, want registered %q", got.Expression, expression.Source)
			}
		})
	}
	for _, tools := range []map[string]*RegisteredTool{nil, {"act": nil}, {"act": {Name: "act", ToolType: ToolTypeExpression}}, {"act": {Name: "other", ToolType: ToolTypeFunction}}, {"act": {Name: "act", ToolType: "unknown"}}} {
		if got, err := ValidateAgentCode("act()", []string{"act"}, tools, choices); err == nil {
			t.Errorf("invalid registry accepted: %v -> %+v", tools, got)
		}
	}
	for _, empty := range []map[string]string{nil, {}} {
		if _, err := ValidateAgentCode(`choose("DONE", "done")`, nil, nil, empty); err == nil {
			t.Error("choice accepted without allowed choices")
		}
	}
	if _, err := ValidateAgentCode("act()", nil, registry, choices); err == nil {
		t.Error("registered but unlisted tool accepted")
	}
}

func TestAgentExecutesRegisteredExpressionWithParams(t *testing.T) {
	const source = `probe.touch(param("input", "value"))`
	f := newApprovalWorkflowFixture(t, source, `choose(description="done", choice="DONE")`)
	tool, err := BuildRegisteredTool(ToolDefinition{Name: "inspect", Source: source})
	if err != nil {
		t.Fatal(err)
	}
	f.args.Tools = []RegisteredTool{*tool}
	f.args.ToolParams = wrapIntoDurableValues(map[string]map[string]any{"input": {"value": "expected"}})
	var observed []string
	probe := scriptrt.ModuleFunc("In-memory probe", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{"touch": scriptrt.MakeStarFn("Record input", []scriptrt.Param{{Name: "value", Doc: "Input to record"}}, nil, func(_ workflow.Context, value string) (string, error) {
			observed = append(observed, value)
			return value, nil
		})}
	})
	f.mod.runtime = scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("probe", probe)))
	result := f.execute()
	if len(observed) != 1 || observed[0] != "expected" || result.Choice != "DONE" || result.TotalErrors != 0 {
		t.Fatalf("observed=%v result=%+v", observed, result)
	}
}

func TestAgentChooseExpressionValidation(t *testing.T) {
	for _, code := range []string{
		`choose("BAD", "done")`,
		`choose(choice="BAD", description="done")`,
		`choose("DONE", probe.touch())`,
		`choose("DONE", b"done")`,
		`choose("DONE", reason="done")`,
	} {
		t.Run(code, func(t *testing.T) {
			tool, err := BuildRegisteredTool(ToolDefinition{Name: "finish", Source: code})
			if err != nil {
				t.Fatal(err)
			}
			if result, err := ValidateAgentCode(code, []string{"finish"}, map[string]*RegisteredTool{"finish": tool}, map[string]string{"DONE": "Done"}); err == nil {
				t.Fatalf("registered expression bypassed choice validation: %+v", result)
			}
		})
	}
	const code = `choose("DONE", "done")`
	tool, err := BuildRegisteredTool(ToolDefinition{Name: "finish", Source: code})
	if err != nil {
		t.Fatal(err)
	}
	for _, choices := range []map[string]string{nil, {}} {
		if result, err := ValidateAgentCode(code, []string{"finish"}, map[string]*RegisteredTool{"finish": tool}, choices); err == nil {
			t.Errorf("registered expression accepted with no allowed choices: %+v", result)
		}
	}
}

func TestAgentChooseExpressionPreservesApproval(t *testing.T) {
	for _, decision := range []string{"approve", "deny"} {
		t.Run(decision, func(t *testing.T) {
			const code = `choose("DONE", "registered")`
			f := newApprovalWorkflowFixture(t, code, `choose("DONE", "fallback")`)
			tool, err := BuildRegisteredTool(ToolDefinition{Name: "finish", Source: code, ApprovalRequired: true})
			if err != nil {
				t.Fatal(err)
			}
			f.args.Tools = []RegisteredTool{*tool}
			requested := false
			f.env.RegisterDelayedCallback(func() {
				state := f.state()
				if state.Pending == nil || state.Pending.ToolName != "finish" || state.Pending.Code != code {
					t.Fatalf("missing registered-expression approval: %+v", state)
				}
				requested = true
				f.vote(state.Pending.CallID, decision)
			}, time.Second)
			result := f.execute()
			wantDescription, wantErrors := "registered", 0
			if decision == "deny" {
				wantDescription, wantErrors = "fallback", 1
			}
			if !requested || result.Choice != "DONE" || result.Description != wantDescription || result.TotalErrors != wantErrors {
				t.Fatalf("approval=%v result=%+v", requested, result)
			}
		})
	}
}

func TestAgentRejectsUnlistedCallsBeforeExecution(t *testing.T) {
	for _, code := range []string{"act(probe.touch())", "probe.act()"} {
		for _, approval := range []bool{false, true} {
			t.Run(code+"/approval="+map[bool]string{false: "off", true: "on"}[approval], func(t *testing.T) {
				f := newApprovalWorkflowFixture(t, code, `choose("DONE", "done")`)
				calls := 0
				probe := scriptrt.ModuleFunc("In-memory probe", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
					count := func(_ workflow.Context) (string, error) { calls++; return "called", nil }
					return scriptrt.StarDict{"touch": scriptrt.MakeStarFn("Count calls", nil, nil, count), "act": scriptrt.MakeStarFn("Count calls", nil, nil, count)}
				})
				f.mod.runtime = scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("probe", probe)))
				f.args.Tools = []RegisteredTool{{Name: "act", ToolType: ToolTypeFunction, ApprovalRequired: approval, Source: "def act():\n    return 'allowed'\n"}}
				requestedApproval := false
				f.env.RegisterDelayedCallback(func() {
					if pending := f.state().Pending; pending != nil {
						requestedApproval = true
						f.vote(pending.CallID, "deny")
					}
				}, time.Second)
				result := f.execute()
				if calls != 0 || requestedApproval || result.TotalErrors != 1 || result.Choice != "DONE" {
					t.Fatalf("calls=%d approval=%v result=%+v", calls, requestedApproval, result)
				}
			})
		}
	}
}
