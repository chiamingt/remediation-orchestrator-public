// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starlarkutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// The mode is recorded separately in the parent and child histories. Leave the
// original command path untouched when replaying runs that omitted it.
func supportsExecutionMode(ctx workflow.Context, mode string) bool {
	switch mode {
	case "", diagnosticMode:
		return true
	case remediationMode:
		return workflow.GetVersion(ctx, remediationPolicyVersionKey, workflow.DefaultVersion, 1) >= 1
	default:
		return false
	}
}

// fixedModuleCall resolves the action without running any tool or reading external state.
// Only a fixed call can spend a grant. Its source and scalar parameters come
// from the same child input used for execution.
func fixedModuleCall(tool RegisteredTool, params map[string]map[string]*scriptrt.DurableValue) (string, bool) {
	var expr syntax.Expr
	switch tool.ToolType {
	case ToolTypeFunction:
		fn, err := starlarkutil.ParseFunction(tool.Source)
		if err != nil {
			return "", false
		}
		body := fn.File.Stmts[0].(*syntax.DefStmt).Body
		if fn.Docstring != "" {
			body = body[1:]
		}
		if len(body) != 1 {
			return "", false
		}
		switch stmt := body[0].(type) {
		case *syntax.ExprStmt:
			expr = stmt.X
		case *syntax.ReturnStmt:
			expr = stmt.Result
		}
	case ToolTypeExpression:
		snippet, err := starlarkutil.ParseCallSnippet(tool.Source)
		if err != nil {
			return "", false
		}
		expr = snippet.Call
	}
	call, ok := expr.(*syntax.CallExpr)
	if !ok {
		return "", false
	}
	method, ok := call.Fn.(*syntax.DotExpr)
	if !ok {
		return "", false
	}
	module, ok := method.X.(*syntax.Ident)
	if !ok {
		return "", false
	}
	args := make([]string, 0, len(call.Args))
	for _, arg := range call.Args {
		prefix := ""
		if kw, ok := arg.(*syntax.BinaryExpr); ok && kw.Op == syntax.EQ {
			key, ok := kw.X.(*syntax.Ident)
			if !ok {
				return "", false
			}
			prefix, arg = key.Name+"=", kw.Y
		}
		value, ok := fixedArgument(arg, params)
		if !ok {
			return "", false
		}
		args = append(args, prefix+value)
	}
	return module.Name + "." + method.Name.Name + "(" + strings.Join(args, ", ") + ")", true
}

func fixedArgument(expr syntax.Expr, params map[string]map[string]*scriptrt.DurableValue) (string, bool) {
	switch arg := expr.(type) {
	case *syntax.Literal:
		if arg.Token == syntax.STRING {
			return starlark.String(arg.Value.(string)).String(), true
		}
		return arg.Raw, true
	case *syntax.UnaryExpr:
		literal, ok := arg.X.(*syntax.Literal)
		if !ok || (literal.Token != syntax.INT && literal.Token != syntax.FLOAT) || (arg.Op != syntax.MINUS && arg.Op != syntax.PLUS) {
			return "", false
		}
		return arg.Op.String() + literal.Raw, true
	case *syntax.Ident:
		return arg.Name, arg.Name == "True" || arg.Name == "False" || arg.Name == "None"
	case *syntax.CallExpr:
		name, ok := arg.Fn.(*syntax.Ident)
		if !ok || name.Name != "param" || len(arg.Args) != 2 {
			return "", false
		}
		module, key, ok := parseParamCall(arg)
		if !ok || params[module][key] == nil {
			return "", false
		}
		switch v := params[module][key].Value.(type) {
		case string:
			return starlark.String(v).String(), true
		case bool:
			return starlark.Bool(v).String(), true
		case int:
			return strconv.Itoa(v), true
		case int64:
			return strconv.FormatInt(v, 10), true
		}
	}
	return "", false
}

type remediationPolicy struct {
	grant        string
	literalCalls map[string]string
	helpers      []RegisteredTool
}

func newRemediationPolicy(args AgentWorkflowArgs, firstAttempt bool) (*remediationPolicy, error) {
	p := &remediationPolicy{literalCalls: make(map[string]string)}
	guards := make(map[string]bool)
	var grantedTool *RegisteredTool
	for _, tool := range args.Tools {
		if tool.ReadOnly && !tool.ApprovalRequired && tool.ToolType == ToolTypeFunction {
			p.helpers = append(p.helpers, tool)
			guards[tool.Name] = true
		}
		if tool.ReadOnly {
			continue
		}
		// Only literal values already in the published definition may be rendered
		// in an approval. Other parent inputs may be sensitive.
		if call, ok := fixedModuleCall(tool, nil); ok {
			p.literalCalls[tool.Name] = call
		}
		if _, exists := args.RemediationGrant[tool.Name]; exists {
			grantedTool = &tool
		}
	}
	for _, tool := range args.Tools {
		if tool.Precondition != "" && (tool.ReadOnly || !guards[tool.Precondition]) {
			return nil, fmt.Errorf("tool %q needs an unconditional, reviewed read-only function as its precondition", tool.Name)
		}
	}
	if len(args.RemediationGrant) > 1 {
		return nil, fmt.Errorf("a remediation child accepts at most one granted action")
	}
	// A mismatched binding requires operator approval, even for the same tool name.
	for name, source := range wfutil.Iterate(args.RemediationGrant) {
		if grantedTool == nil {
			return nil, fmt.Errorf("remediation grant %q requires a registered consequential tool", name)
		}
		actual, ok := fixedModuleCall(*grantedTool, args.ToolParams)
		if !ok {
			return nil, fmt.Errorf("remediation grant %q requires a registered consequential tool with a fixed module call", name)
		}
		expected, ok := fixedModuleCall(RegisteredTool{ToolType: ToolTypeExpression, Source: source}, nil)
		if !ok {
			return nil, fmt.Errorf("remediation grant %q requires a module call with literal arguments", name)
		}
		// A retried workflow starts without the prior attempt's consumption state.
		if firstAttempt && expected == actual {
			p.grant = name
		}
	}
	return p, nil
}

// Protected wrappers are loaded only into a private session, so another proposal
// cannot invoke them as helpers. Authorization and preflight run before dispatch.
func (p *remediationPolicy) execute(ctx workflow.Context, deadline time.Time, mod *Module, shared *scriptrt.REPLSession, modifiers []scriptrt.ThreadModifier, tool *RegisteredTool, code string, opts []scriptrt.REPLExecuteOption) (starlark.Value, string, error) {
	if tool.Precondition != "" {
		ready, _, err := shared.Execute(tool.Precondition+"()", opts...)
		if err != nil {
			return nil, "", fmt.Errorf("precondition %q: %w", tool.Precondition, err)
		}
		if ready != starlark.True {
			return nil, "", fmt.Errorf("precondition %q must return True to proceed", tool.Precondition)
		}
	}
	session := shared
	if !tool.ReadOnly || tool.ApprovalRequired {
		session = scriptrt.NewREPLSession(mod.runtime, nil, modifiers...)
		if err := mod.preloadTools(session, p.helpers, opts...); err != nil {
			return nil, "", err
		}
		if err := mod.preloadTools(session, []RegisteredTool{*tool}, opts...); err != nil {
			return nil, "", err
		}
	}
	if err := callExecutionError(ctx, deadline); err != nil {
		return nil, "", err
	}
	if tool.Name == p.grant {
		// An error after dispatch can represent a partial effect. A new attempt
		// requires independent authorization even when the tool reports failure.
		p.grant = ""
	}
	return session.Execute(code, opts...)
}
