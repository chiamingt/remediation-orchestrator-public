// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starlarkutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// ValidateResult contains the result of agent code validation
type ValidateResult struct {
	Command      string
	IsChooseCall bool
	IsExpression bool
	Expression   string
}

type CodeValidator struct {
	allowedTools    []string
	registeredTools map[string]*RegisteredTool
	validChoices    map[string]string
}

func (cv *CodeValidator) Validate(code string) (*ValidateResult, error) {
	trimmed := strings.TrimSpace(code)
	if trimmed == "" {
		return nil, fmt.Errorf("empty code provided")
	}
	expr, err := starlarkutil.ValidateSingleExpression(trimmed)
	if err != nil {
		return nil, fmt.Errorf("error parsing code: %w", err)
	}
	if err = starlarkutil.ValidateNoDangerousOperations(expr); err != nil {
		return nil, err
	}

	call, _ := starlarkutil.UnwrapParenExpr(expr).(*syntax.CallExpr)
	var ident *syntax.Ident
	if call != nil {
		ident, _ = starlarkutil.UnwrapParenExpr(call.Fn).(*syntax.Ident)
	}
	// Registering an expression must not bypass the final-choice contract.
	var choiceResult *ValidateResult
	if ident != nil && ident.Name == "choose" {
		choiceResult, err = cv.validateChooseCall(call)
		if err != nil {
			return nil, err
		}
	}

	// Expression tools authorize the stored source, including its fixed arguments.
	normalized := starlarkutil.NormalizeExpression(trimmed)
	hash := sha256.Sum256([]byte(normalized))
	hashString := hex.EncodeToString(hash[:])
	for _, name := range cv.allowedTools {
		tool := cv.registeredTools[name]
		if tool != nil && tool.Name == name && tool.ToolType == ToolTypeExpression && tool.SourceHash == hashString {
			// Normalization can equate different syntax; check the source that will execute.
			snippet, err := starlarkutil.ParseCallSnippet(tool.Source)
			if err != nil {
				return nil, fmt.Errorf("invalid registered expression tool %q: %w", name, err)
			}
			if snippet.ModuleName == "" && snippet.FunctionName == "choose" {
				if _, err := cv.validateChooseCall(snippet.Call); err != nil {
					return nil, err
				}
			}
			return &ValidateResult{Command: name, IsExpression: true, Expression: tool.Source}, nil
		}
	}

	if choiceResult != nil {
		return choiceResult, nil
	}
	if call == nil {
		return nil, fmt.Errorf("generated code must call a tool() directly")
	}
	// A short-name match must never authorize a different module's function.
	if ident == nil {
		return nil, fmt.Errorf("generated code must call a bare tool name or an exact registered expression")
	}
	if err := starlarkutil.ValidateFunctionInList(ident.Name, cv.allowedTools); err != nil {
		return nil, err
	}
	tool := cv.registeredTools[ident.Name]
	if tool == nil || tool.Name != ident.Name || tool.ToolType != ToolTypeFunction {
		return nil, fmt.Errorf("tool %q is not a registered function tool", ident.Name)
	}
	// Reject arguments before evaluation: even an eventual arity error is too late
	// to prevent side effects in a nested argument expression.
	if len(call.Args) != 0 {
		return nil, fmt.Errorf("function tool %q must be called without arguments", ident.Name)
	}
	return &ValidateResult{Command: ident.Name}, nil
}

func (cv *CodeValidator) validateChooseCall(call *syntax.CallExpr) (*ValidateResult, error) {
	names := [...]string{"choice", "description"}
	values := make(map[string]string, len(names))
	keywordSeen := false
	for i, arg := range call.Args {
		var name string
		if keyword, ok := arg.(*syntax.BinaryExpr); ok && keyword.Op == syntax.EQ {
			ident, ok := keyword.X.(*syntax.Ident)
			if !ok || (ident.Name != "choice" && ident.Name != "description") {
				return nil, fmt.Errorf("choose() accepts only choice and description")
			}
			name, arg, keywordSeen = ident.Name, keyword.Y, true
		} else {
			if keywordSeen || i >= len(names) {
				return nil, fmt.Errorf("choose() requires choice and description without extra positional arguments")
			}
			name = names[i]
		}
		if _, exists := values[name]; exists {
			return nil, fmt.Errorf("choose() argument %q was supplied more than once", name)
		}
		literal, ok := starlarkutil.UnwrapParenExpr(arg).(*syntax.Literal)
		if !ok || literal.Token != syntax.STRING {
			return nil, fmt.Errorf("choose() argument %q must be a literal string", name)
		}
		value, ok := literal.Value.(string)
		if !ok {
			return nil, fmt.Errorf("choose() argument %q must be a literal string", name)
		}
		values[name] = value
	}
	if len(values) != len(names) {
		return nil, fmt.Errorf("choose() requires both choice and description")
	}
	if _, ok := cv.validChoices[values["choice"]]; !ok {
		return nil, fmt.Errorf("invalid choice %q in choose() call", values["choice"])
	}
	return &ValidateResult{Command: "choose", IsChooseCall: true}, nil
}
