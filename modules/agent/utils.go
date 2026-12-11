// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starlarkutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

func (mod *Module) extractCodeFromResponse(response string) string {
	lines := strings.Split(response, "\n")
	var codeLines []string
	inCodeBlock := false

	for _, line := range lines {
		trimmedLine := strings.TrimSpace(line)

		if !inCodeBlock && strings.HasPrefix(trimmedLine, "```starlark") {
			inCodeBlock = true
			continue
		}
		if inCodeBlock && strings.HasPrefix(trimmedLine, "```") {
			break
		}

		if inCodeBlock {
			codeLines = append(codeLines, line)
		}
	}

	if len(codeLines) > 0 {
		return strings.Join(codeLines, "\n")
	}

	return ""
}

func (mod *Module) removeCodeBlockFromResponse(response string) string {
	lines := strings.Split(response, "\n")
	var resultLines []string
	inCodeBlock := false

	for _, line := range lines {
		trimmedLine := strings.TrimSpace(line)

		// Detect code block boundaries
		if strings.HasPrefix(trimmedLine, "```starlark") {
			inCodeBlock = true
			continue
		}
		if trimmedLine == "```" && inCodeBlock {
			inCodeBlock = false
			continue
		}

		// Keep all lines outside code blocks
		if !inCodeBlock {
			resultLines = append(resultLines, line)
		}
	}

	return strings.Join(resultLines, "\n")
}

func createChooseBuiltin() *starlark.Builtin {
	return starlark.NewBuiltin("choose", func(thread *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var choice, description string
		if err := starlark.UnpackArgs("choose", args, kwargs, "choice", &choice, "description", &description); err != nil {
			return nil, err
		}

		return &ChoiceResult{
			Choice:      choice,
			Description: description,
		}, nil
	})
}

func extractChoiceFromValue(val starlark.Value) *ChoiceResult {
	if choiceResult, ok := val.(*ChoiceResult); ok {
		return choiceResult
	}
	return nil
}

// createParamBuiltin returns a starlark builtin function `param(module, key)`
func createParamBuiltin(rt *scriptrt.Runtime, toolParamsMap map[string]map[string]any) *starlark.Builtin {
	return starlark.NewBuiltin("param", func(_ *starlark.Thread, _ *starlark.Builtin, argsT starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var modName, key string
		if err := starlark.UnpackArgs("param", argsT, kwargs, "module", &modName, "key", &key); err != nil {
			return nil, err
		}
		modKV, ok := toolParamsMap[modName]
		if !ok {
			return nil, fmt.Errorf("param: unknown module %q", modName)
		}
		val, ok := modKV[key]
		if !ok {
			return nil, fmt.Errorf("param: key %q missing in module %q", key, modName)
		}

		// If the value is already a starlark.Value
		if sv, ok := val.(starlark.Value); ok {
			return sv, nil
		}

		// Use scriptrt to convert arbitrary Go values
		starWrapper := scriptrt.MakeStarValue("param value", val)
		starVal, err := starWrapper.ToStarValue(rt, "param")
		if err != nil {
			return nil, fmt.Errorf("param: failed to convert value for %s.%s to starlark type: %w", modName, key, err)
		}
		return starVal, nil
	})
}

// ValidateAgentCode validates generated agent code and returns enhanced errors
func ValidateAgentCode(code string, allowedTools []string, registeredTools map[string]*RegisteredTool, validChoices map[string]string) (*ValidateResult, error) {
	validator := &CodeValidator{
		allowedTools:    allowedTools,
		registeredTools: registeredTools,
		validChoices:    validChoices,
	}
	return validator.Validate(code)
}

// validateToolParams validates that all required parameters are present for the specified tools
func validateToolParams(tools []RegisteredTool, toolParams map[string]map[string]any) error {
	type toolMissing struct {
		tool    string
		missing []string
	}
	var missingList []toolMissing

	for _, tool := range tools {

		var missing []string

		for module, keys := range wfutil.Iterate(tool.RequiredParams) {
			modParams, hasModule := toolParams[module]
			if !hasModule {
				missing = append(missing, fmt.Sprintf("module %q", module))
				continue
			}

			for _, key := range keys {
				if _, hasKey := modParams[key]; !hasKey {
					missing = append(missing, fmt.Sprintf("%s.%s", module, key))
				}
			}
		}

		if len(missing) > 0 {
			missingList = append(missingList, toolMissing{tool: tool.Name, missing: missing})
		}
	}

	if len(missingList) > 0 {
		var errors []string
		for _, tm := range missingList {
			errors = append(errors, fmt.Sprintf("tool %q missing: %s",
				tm.tool, strings.Join(tm.missing, ", ")))
		}
		return fmt.Errorf("tool params validation failed:\n%s",
			strings.Join(errors, "\n"))
	}

	return nil
}

// BuildRegisteredTool creates a RegisteredTool from a ToolDefinition without storing it
func BuildRegisteredTool(toolDef ToolDefinition) (*RegisteredTool, error) {
	trimmed := strings.TrimSpace(toolDef.Source)

	if toolDef.Name == "" {
		return nil, fmt.Errorf("tool name cannot be empty")
	}

	// Try to parse as a function first
	funcInfo, err := starlarkutil.ParseFunction(trimmed, starlarkutil.ParseFunctionOptions{
		ValidateStatements: []func(syntax.Stmt) error{starlarkutil.ValidateNoDangerousStmt},
	})
	if err == nil {
		// Successfully parsed as a function
		// Validate that the function is arg-free
		if toolDef.remediation && funcInfo.Name != toolDef.Name {
			return nil, fmt.Errorf("tool %q defines a different function", toolDef.Name)
		}
		if len(funcInfo.Params) > 0 {
			return nil, fmt.Errorf("tool %q must be arg-free", funcInfo.Name)
		}

		// Validate that docstring exists and is not empty
		if funcInfo.Docstring == "" {
			return nil, fmt.Errorf("function %q must start with a string literal docstring", funcInfo.Name)
		}

		// Extract param calls from the function
		requiredParams, _ := ExtractParamCallsFromFile(funcInfo.File)

		hash := sha256.Sum256([]byte(trimmed))
		hashStr := hex.EncodeToString(hash[:])

		return &RegisteredTool{
			Name:             funcInfo.Name,
			Docstring:        funcInfo.Docstring,
			ApprovalRequired: toolDef.ApprovalRequired,
			ReadOnly:         toolDef.readOnly,
			Precondition:     toolDef.precondition,
			Source:           toolDef.Source,
			SourceHash:       hashStr,
			RequiredParams:   requiredParams,
			ToolType:         ToolTypeFunction,
		}, nil
	}

	// Not a function, try to parse as an expression/call snippet
	snippet, err := starlarkutil.ParseCallSnippet(trimmed, starlarkutil.ParseCallSnippetOptions{
		ValidateExpressions: []func(syntax.Expr) error{starlarkutil.ValidateNoDangerousOperations},
		RequireFunctionCall: true,
		MinArgs:             -1,
	})
	if err != nil {
		return nil, fmt.Errorf("invalid tool source - not a valid function or expression: %w", err)
	}

	// Extract param calls from the expression
	requiredParams := ExtractParamCallsFromExpr(snippet.Expr)

	// The normalized expression string is already computed by ParseCallSnippet
	normalizedHash := sha256.Sum256([]byte(snippet.ExprString))
	normalizedHashStr := hex.EncodeToString(normalizedHash[:])

	source := snippet.ExprString
	if toolDef.remediation {
		source = trimmed // Execute the parent-authored expression, including tuple syntax.
	}
	return &RegisteredTool{
		Name:             toolDef.Name,
		Docstring:        snippet.Docstring,
		ApprovalRequired: toolDef.ApprovalRequired,
		ReadOnly:         toolDef.readOnly,
		Precondition:     toolDef.precondition,
		Source:           source,
		SourceHash:       normalizedHashStr,
		RequiredParams:   requiredParams,
		ToolType:         ToolTypeExpression,
		ModuleName:       snippet.ModuleName,
		FunctionName:     snippet.FunctionName,
	}, nil
}

// processTools processes tool definitions from execute() and returns RegisteredTools
func processTools(tools map[string]any, toolParams map[string]map[string]any) ([]RegisteredTool, error) {
	toolDefs, err := extractToolDefinitions(tools)
	if err != nil {
		return nil, err
	}

	return buildAndValidateTools(toolDefs, toolParams)
}

// extractToolDefinitions converts map[string]any tool definitions into ToolDefinition structs
func extractToolDefinitions(tools map[string]any) ([]ToolDefinition, error) {
	var toolDefs []ToolDefinition

	for name, toolInfo := range wfutil.Iterate(tools) {
		info, ok := toolInfo.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("invalid tool definition format for %s", name)
		}

		source, sourceOk := info["source"].(string)
		if !sourceOk {
			continue
		}

		approvalRequired, _ := info["approval_required"].(bool)

		toolDefs = append(toolDefs, ToolDefinition{
			Name:             name,
			Source:           source,
			ApprovalRequired: approvalRequired,
		})
	}

	return toolDefs, nil
}

// buildAndValidateTools builds RegisteredTool structs and validates required parameters
func buildAndValidateTools(toolDefs []ToolDefinition, toolParams map[string]map[string]any) ([]RegisteredTool, error) {
	var registeredTools []RegisteredTool

	for _, toolDef := range toolDefs {
		tool, err := BuildRegisteredTool(toolDef)
		if err != nil {
			return nil, fmt.Errorf("failed to build tool %s: %w", toolDef.Name, err)
		}
		if ref := toolDef.approvalTargetParam; ref != [2]string{} {
			target, ok := toolParams[ref[0]][ref[1]].(string)
			if !ok || strings.TrimSpace(target) == "" || !slices.Contains(tool.RequiredParams[ref[0]], ref[1]) {
				return nil, fmt.Errorf("tool %q: approval target must reference a non-empty string parameter used by the action", tool.Name)
			}
			tool.ApprovalTarget = target
		}
		registeredTools = append(registeredTools, *tool)
	}

	if err := validateToolParams(registeredTools, toolParams); err != nil {
		return nil, fmt.Errorf("tool validation failed: %w", err)
	}

	return registeredTools, nil
}

// RegistryToolConfig holds metadata for a tool loaded from registry
type RegistryToolConfig struct {
	Name             string
	ApprovalRequired bool
}

// diagnosticToolDefinitions selects trusted declarations before resolving registry sources
// or checking parameters. Excluded tools need not be available to a diagnostic caller.
func diagnosticToolDefinitions(tools []interface{}) ([]interface{}, error) {
	var allowed []interface{}
	for i, raw := range tools {
		def, ok := raw.(map[string]any)
		if !ok {
			continue // Bare functions and names have no read-only declaration.
		}
		value, exists := def["read_only"]
		if !exists {
			continue
		}
		readOnly, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("tool at index %d: read_only must be a boolean", i)
		}
		if readOnly {
			if approval, exists := def["approval_required"]; exists {
				if _, ok := approval.(bool); !ok {
					return nil, fmt.Errorf("tool at index %d: approval_required must be a boolean", i)
				}
			}
			allowed = append(allowed, raw)
		}
	}
	return allowed, nil
}

// policyTools is the child-side boundary used for preload, prompting and validation.
func policyTools(tools []RegisteredTool, mode string) ([]RegisteredTool, error) {
	var allowed []RegisteredTool
	names := make(map[string]bool)
	approvalByCall := make(map[string]bool)
	for _, tool := range tools {
		if mode == diagnosticMode && !tool.ReadOnly {
			continue
		}
		if (mode == remediationMode && tool.Name == "") || names[tool.Name] || tool.Name == "choose" || tool.Name == "param" {
			return nil, fmt.Errorf("ambiguous %s tool name %q", mode, tool.Name)
		}
		names[tool.Name] = true
		var call string
		switch tool.ToolType {
		case ToolTypeFunction:
			// A default parameter can execute code when the REPL defines the function,
			// before the call-bound approval check. Only preload inert definitions.
			fn, err := starlarkutil.ParseFunction(tool.Source)
			if err != nil || fn.Name != tool.Name || len(fn.File.Stmts[0].(*syntax.DefStmt).Params) != 0 {
				return nil, fmt.Errorf("%s tool %q must define a single matching function without parameters", mode, tool.Name)
			}
			call = tool.Name + "()"
		case ToolTypeExpression:
			call = starlarkutil.NormalizeExpression(tool.Source)
		default:
			return nil, fmt.Errorf("unknown %s tool type %q", mode, tool.ToolType)
		}
		// Expression tools are resolved before function tools. Identical calls must
		// require the same approval regardless of which registration matches first.
		if required, exists := approvalByCall[call]; exists {
			if mode == remediationMode {
				return nil, fmt.Errorf("ambiguous remediation call for tool %q", tool.Name)
			}
			if required != tool.ApprovalRequired {
				return nil, fmt.Errorf("conflicting approval requirements for %s tool %q", mode, tool.Name)
			}
		}
		approvalByCall[call] = tool.ApprovalRequired
		allowed = append(allowed, tool)
	}
	return allowed, nil
}

// buildAndValidateAllTools builds and validates all tools (inline + registry)
func buildAndValidateAllTools(tls *scriptrt.ThreadLocalStorage, parentScript *scriptrt.Script, loadedScripts []*scriptrt.Script, tools []interface{}, toolParams map[string]map[string]any, remediation bool) ([]RegisteredTool, error) {
	if len(tools) == 0 {
		return nil, nil
	}

	// Collect all tool definitions (inline + registry)
	var allToolDefs []ToolDefinition
	seenNames := make(map[string]bool) // Track duplicates
	var registryReqs []ToolDefinition

	for i, item := range tools {
		def := ToolDefinition{remediation: remediation}
		var hasSource bool

		switch v := item.(type) {
		case string:
			def.Name = v

		case *starlark.Function:
			def.Name = v.Name()

		case starlark.Value:
			if fn, ok := v.(*starlark.Function); ok {
				def.Name = fn.Name()
			} else {
				return nil, fmt.Errorf("invalid tool at index %d: expected string, function, or dict, got starlark.Value of type %T", i, v)
			}

		case map[string]any:
			nameVal, hasName := v["tool"]
			if !hasName {
				return nil, fmt.Errorf("tool dict at index %d missing 'tool' key", i)
			}

			// Handle both string and *starlark.Function as tool name
			if fn, ok := nameVal.(*starlark.Function); ok {
				def.Name = fn.Name()
			} else if name, ok := nameVal.(string); ok {
				def.Name = name
			} else {
				return nil, fmt.Errorf("tool dict at index %d has invalid 'tool' value: expected string or function, got %T", i, nameVal)
			}

			// Extract source if present (inline tool)
			if sourceVal, hasSourceVal := v["source"]; hasSourceVal {
				def.Source, hasSource = sourceVal.(string)
				if !hasSource {
					return nil, fmt.Errorf("tool dict at index %d has non-string 'source' value: %T", i, sourceVal)
				}
			}

			// Extract approval_required
			if approvalVal, hasApproval := v["approval_required"]; hasApproval {
				if approvalBool, ok := approvalVal.(bool); ok {
					def.ApprovalRequired = approvalBool
				}
			}

			if remediation {
				for _, key := range []string{"read_only", "approval_required"} {
					if value, found := v[key]; found {
						if _, ok := value.(bool); !ok {
							return nil, fmt.Errorf("tool %q: %s must be a boolean", def.Name, key)
						}
					}
				}
				def.readOnly, _ = v["read_only"].(bool)
				if ref, found := v["approval_target_param"]; found {
					keys, ok := ref.([]any)
					if !ok || len(keys) != 2 {
						return nil, fmt.Errorf("tool %q: approval_target_param requires [module, key]", def.Name)
					}
					module, _ := keys[0].(string)
					key, _ := keys[1].(string)
					if module == "" || key == "" {
						return nil, fmt.Errorf("tool %q: approval_target_param requires non-empty module and key names", def.Name)
					}
					def.approvalTargetParam = [2]string{module, key}
				}
				if guard, exists := v["precondition"]; exists {
					name, ok := guard.(string)
					if !ok || name == "" {
						return nil, fmt.Errorf("tool %q: precondition must name a reviewed read-only function", def.Name)
					}
					def.precondition = name
				}
			}

		default:
			return nil, fmt.Errorf("invalid tool at index %d: expected string, function, or dict, got %T", i, item)
		}

		// Check for duplicates
		if seenNames[def.Name] {
			return nil, fmt.Errorf("duplicate tool name %q at index %d", def.Name, i)
		}
		seenNames[def.Name] = true

		// Build tool definition
		if hasSource {
			// Inline tool with source code
			allToolDefs = append(allToolDefs, def)
		} else {
			// Registry tool - resolve from script closure / REPL cache after we know all needed names.
			registryReqs = append(registryReqs, def)
		}
	}

	if len(registryReqs) > 0 {
		// Prefer REPL cache only when no script context is available.
		if parentScript == nil && len(loadedScripts) == 0 && tls != nil && tls.HasFunctionSources() {
			functions := tls.GetFunctionSources()
			for _, req := range registryReqs {
				source, found := functions[req.Name]
				if !found {
					return nil, fmt.Errorf(
						"tool %q was not found in the current context. "+
							"All agent tools must be defined in the same REPL session as agent.execute() or provided inline with 'source'",
						req.Name,
					)
				}
				req.Source = source
				allToolDefs = append(allToolDefs, req)
			}
		} else {
			if parentScript == nil {
				return nil, fmt.Errorf("cannot resolve registry tools without a parent script context")
			}

			wanted := make(map[string]struct{}, len(registryReqs))
			for _, req := range registryReqs {
				wanted[req.Name] = struct{}{}
			}

			// Build dependency module -> function name -> source.
			deps := make([]*scriptrt.Script, 0, len(loadedScripts))
			for _, sc := range loadedScripts {
				if sc != nil {
					deps = append(deps, sc)
				}
			}
			sort.SliceStable(deps, func(i, j int) bool { return deps[i].Name < deps[j].Name })

			depFn := make(map[string]map[string]string, len(deps))
			for _, sc := range deps {
				fns, err := starlarkutil.ExtractFunctions(sc.Name, sc.Contents, sc.ID, sc.ContentsSHA256)
				if err != nil {
					return nil, fmt.Errorf("failed to parse functions from script %q: %w", sc.Name, err)
				}
				m := make(map[string]string, len(fns))
				for _, fn := range fns {
					m[fn.Name] = fn.Source
				}
				depFn[sc.Name] = m
			}

			resolveImported := func(module, from string) (string, bool) {
				if m, ok := depFn[module]; ok {
					src, ok2 := m[from]
					return src, ok2
				}
				return "", false
			}

			bound, err := starlarkutil.ResolveBoundFunctionSources(parentScript.Name, parentScript.Contents, wanted, resolveImported)
			if err != nil {
				return nil, fmt.Errorf("failed to resolve tool bindings from root script %q: %w", parentScript.Name, err)
			}

			// Add tool defs in the original requested order, using the final bound name in the root script.
			for _, req := range registryReqs {
				src, ok := bound[req.Name]
				if !ok || strings.TrimSpace(src) == "" {
					return nil, fmt.Errorf(
						"tool %q is not available as a function in root script %q. "+
							"Tools must be either defined as `def %s(): ...` in the root script, or explicitly imported via load(..., %q) from a dependency script",
						req.Name, parentScript.Name, req.Name, req.Name,
					)
				}
				req.Source = src
				allToolDefs = append(allToolDefs, req)
				if tls != nil {
					tls.SetFunctionSource(req.Name, src)
				}
			}
		}
	}

	// Build and validate ALL tools together using the same pipeline
	return buildAndValidateTools(allToolDefs, toolParams)
}

// performRemainingTimeCheck checks the workflow context and remaining time,
// returns an urgency message if in urgency zone (<=10% remaining), or an error if timed out.
func (mod *Module) performRemainingTimeCheck(
	ctx workflow.Context,
	workflowTimeout time.Duration,
	workflowStartTime time.Time,
) (string, error) {
	if ctx.Err() != nil {
		workflow.GetLogger(ctx).Error("Workflow context canceled or deadline exceeded", "error", ctx.Err())
		mod.recordIterationError(ctx, "workflow_timeout")
		return "", fmt.Errorf("workflow context canceled or deadline exceeded: %w", ctx.Err())
	}

	if workflowTimeout <= 0 {
		return "", nil
	}

	now := workflow.Now(ctx)
	elapsed := now.Sub(workflowStartTime)
	remaining := workflowTimeout - elapsed

	if remaining <= 0 {
		workflow.GetLogger(ctx).Error("Workflow timed out", "elapsed", elapsed, "timeout", workflowTimeout)
		mod.recordIterationError(ctx, "workflow_timeout")
		return "", fmt.Errorf("workflow timed out")
	}

	urgencyThreshold := workflowTimeout / 10
	if remaining <= urgencyThreshold {
		var timeLeftStr string
		if remaining < time.Minute {
			timeLeftStr = fmt.Sprintf("%.0f seconds", remaining.Seconds())
		} else {
			timeLeftStr = fmt.Sprintf("%.1f minutes", remaining.Minutes())
		}

		urgencyMsg := fmt.Sprintf(
			"TIME CRITICAL: Only %s remaining! You MUST call choose(CHOICE, DESCRIPTION) NOW or the workflow will timeout!", timeLeftStr,
		)

		workflow.GetLogger(ctx).Warn("In urgency zone", "remaining", remaining, "threshold", urgencyThreshold)
		return urgencyMsg, nil
	}

	return "", nil
}
