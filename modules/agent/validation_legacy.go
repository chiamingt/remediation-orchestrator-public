// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starlarkutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// The original validator is retained only for workflows without the validation version marker.
// Preserve its decisions and errors until their recorded histories can be retired.
type legacyCodeValidator struct {
	allowedTools    []string
	registeredTools map[string]*RegisteredTool
	validChoices    map[string]string
}

func (cv *legacyCodeValidator) Validate(code string) (*ValidateResult, error) {
	trimmed := strings.TrimSpace(code)
	if trimmed == "" {
		return nil, fmt.Errorf("empty code provided")
	}

	expr, err := starlarkutil.ValidateSingleExpression(trimmed)
	if err != nil {
		return nil, fmt.Errorf("error parsing code: %w", err)
	}

	if err := starlarkutil.ValidateNoDangerousOperations(expr); err != nil {
		return nil, err
	}

	// Try expression tool validator first
	expressionValidator := &legacyExpressionToolValidator{
		registeredTools: cv.registeredTools,
		allowedTools:    cv.allowedTools,
	}
	if result, _ := expressionValidator.validate(trimmed); result != nil {
		return result, nil
	}

	// Function tool validator handles all remaining cases
	functionValidator := &legacyFunctionToolValidator{
		allowedTools: cv.allowedTools,
		validChoices: cv.validChoices,
	}
	return functionValidator.validate(expr)
}

type legacyExpressionToolValidator struct {
	registeredTools map[string]*RegisteredTool
	allowedTools    []string
}

func (v *legacyExpressionToolValidator) validate(code string) (*ValidateResult, error) {
	normalized := starlarkutil.NormalizeExpression(code)
	normalizedHash := sha256.Sum256([]byte(normalized))
	normalizedHashStr := hex.EncodeToString(normalizedHash[:])

	for _, toolName := range v.allowedTools {
		if tool, exists := v.registeredTools[toolName]; exists && tool.ToolType == ToolTypeExpression {
			if tool.SourceHash == normalizedHashStr {
				return &ValidateResult{
					Command:      tool.Name,
					IsChooseCall: false,
					IsExpression: true,
					Expression:   tool.Source,
				}, nil
			}
		}
	}

	return nil, fmt.Errorf("not a registered expression tool")
}

type legacyFunctionToolValidator struct {
	allowedTools []string
	validChoices map[string]string
}

func (v *legacyFunctionToolValidator) validate(expr syntax.Expr) (*ValidateResult, error) {
	// Extract the top-level function call
	call, fnName, err := starlarkutil.ExtractTopLevelFunctionCall(expr)
	if err != nil {
		return nil, fmt.Errorf("generated code must call a tool() directly: %w", err)
	}

	// Count tool calls to ensure there's exactly one from our allowed list
	toolCallCount := starlarkutil.CountFunctionCalls(expr, v.allowedTools)
	if toolCallCount == 0 && fnName != "choose" {
		return nil, fmt.Errorf("no tool call found in the code - you must call one of the allowed tools: %v, or use choose()", v.allowedTools)
	}
	if toolCallCount > 1 {
		return nil, fmt.Errorf("multiple tool calls detected (%d) - you must make exactly ONE tool call per iteration.\nRemember: Call ONE tool, examine its output, then decide what to do next", toolCallCount)
	}

	// Special case: check if this is a choose call
	if fnName == "choose" {
		return v.validateChooseCall(call)
	}

	// Validate the top-level call is in the allowed list
	if err := starlarkutil.ValidateFunctionInList(fnName, v.allowedTools); err != nil {
		return nil, fmt.Errorf("tool %q is not allowed in this context. Allowed tools: %v", fnName, v.allowedTools)
	}

	return &ValidateResult{
		Command:      fnName,
		IsChooseCall: false,
		IsExpression: false,
	}, nil
}

func (v *legacyFunctionToolValidator) validateChooseCall(call *syntax.CallExpr) (*ValidateResult, error) {
	functionCallCount := starlarkutil.CountFunctionCallsInArguments(call)
	if functionCallCount > 0 {
		return nil, fmt.Errorf("choose() arguments must be plain literals - found %d function call(s).\nCall functions separately first to gather information, then use choose() with literal string values based on what you learned", functionCallCount)
	}

	if v.validChoices != nil && len(call.Args) > 0 {
		if lit, ok := call.Args[0].(*syntax.Literal); ok {
			if choiceValue, ok := lit.Value.(string); ok {
				if _, valid := v.validChoices[choiceValue]; !valid {
					var choices []string
					for choice := range wfutil.Iterate(v.validChoices) {
						choices = append(choices, choice)
					}
					return nil, fmt.Errorf("invalid choice '%s' in choose() call. Valid choices are: %v", choiceValue, choices)
				}
			}
		}
	}

	return &ValidateResult{
		Command:      "choose",
		IsChooseCall: true,
		IsExpression: false,
	}, nil
}

func validateAgentCodeLegacy(code string, allowedTools []string, registeredTools map[string]*RegisteredTool, validChoices map[string]string) (*ValidateResult, error) {
	return (&legacyCodeValidator{allowedTools: allowedTools, registeredTools: registeredTools, validChoices: validChoices}).Validate(code)
}
