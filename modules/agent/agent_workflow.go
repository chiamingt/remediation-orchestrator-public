// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

var approveOrDenySignalName = "approve-deny-code"

const agentAmbientFeatureFlagsVersionKey = "agent-ambient-feature-flags"

const agentCodeValidationVersionKey = "agent-code-validation"

const responseFormatInstruction = "Return exactly one ```starlark code block per reply, with the closing ``` on its own line."

// AgentWorkflow is the Temporal-compatible wrapper.
func (mod *Module) AgentWorkflow(ctx workflow.Context, args AgentWorkflowArgs) (*AgentWorkflowResults, error) {
	version := workflow.GetVersion(ctx, agentCallApprovalVersionKey, workflow.DefaultVersion, 1)
	state := &ApprovalState{}
	if version >= 1 {
		state.ProtocolVersion = 1
	}
	if err := workflow.SetQueryHandler(ctx, approvalStateQueryName, func() (ApprovalState, error) { return *state, nil }); err != nil {
		return nil, err
	}
	defer func() { state.Pending = nil }()
	result := mod.agentWorkflowImpl(ctx, args, state)
	if version >= 1 && ctx.Err() != nil {
		return nil, temporal.NewCanceledError()
	}
	return result, nil
}

// agentWorkflowImpl is the actual implementation of the agent workflow
func (mod *Module) agentWorkflowImpl(ctx workflow.Context, args AgentWorkflowArgs, approvalState *ApprovalState) *AgentWorkflowResults {
	// Version gate: (v0) skip indexing, new workflows (v1+) enable it
	enableIndexing := workflow.GetVersion(ctx, "agent-self-indexing", workflow.DefaultVersion, 1) >= 1

	// Validation changes which commands are emitted; old histories need their original decisions.
	validateCode := ValidateAgentCode
	validationVersion := workflow.GetVersion(ctx, agentCodeValidationVersionKey, workflow.DefaultVersion, 1)
	if validationVersion == workflow.DefaultVersion {
		validateCode = validateAgentCodeLegacy
	}

	// The mode is frozen in the child input. Histories written before the field existed
	// follow the original command path, including their original approval and validation versions.
	var remediation *remediationPolicy
	if len(args.RemediationGrant) > 0 && args.ExecutionMode != remediationMode {
		return &AgentWorkflowResults{Choice: "ERROR", Description: "a remediation grant requires remediation mode", TotalErrors: 1}
	}
	if args.ExecutionMode != "" {
		if !supportsExecutionMode(ctx, args.ExecutionMode) || validationVersion < 1 || approvalState.ProtocolVersion < 1 {
			return &AgentWorkflowResults{Choice: "ERROR", Description: "unsupported agent execution policy or workflow version", TotalErrors: 1}
		}
		var err error
		args.Tools, err = policyTools(args.Tools, args.ExecutionMode)
		if err == nil && args.ExecutionMode == remediationMode {
			remediation, err = newRemediationPolicy(args, workflow.GetInfo(ctx).Attempt <= 1)
		}
		if err != nil {
			return &AgentWorkflowResults{Choice: "ERROR", Description: err.Error(), TotalErrors: 1}
		}
	}

	workflowTimeout := mod.config.GetWorkflowTimeout(ctx)
	workflowStartTime := workflow.Now(ctx)
	var deadline time.Time
	if workflowTimeout > 0 {
		deadline = workflowStartTime.Add(workflowTimeout)
	}
	info := workflow.GetInfo(ctx)
	wfID := info.WorkflowExecution.ID
	runID := info.WorkflowExecution.RunID

	var parentWorkflowID, parentRunID *string
	if info.ParentWorkflowExecution != nil {
		parentWorkflowID = &info.ParentWorkflowExecution.ID
		parentRunID = &info.ParentWorkflowExecution.RunID
	}

	tls := scriptrt.NewThreadLocalStorage("", "")
	ctx = scriptrt.WithThreadLocalStorageInContext(ctx, tls)

	// Build tools map
	toolsMap := make(map[string]*RegisteredTool)
	for i := range args.Tools {
		toolsMap[args.Tools[i].Name] = &args.Tools[i]
	}

	// Initialize REPL
	unwrappedParams := unwrapDurableValues(args)
	threadModifiers := []scriptrt.ThreadModifier{scriptrt.WithTemporalThreadModifier(ctx), scriptrt.WithFunctionHooks(mod.functionHooks...)}
	if workflow.GetVersion(ctx, agentAmbientFeatureFlagsVersionKey, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		initialFeatureFlags := args.InitialFeatureFlags
		if initialFeatureFlags == nil {
			flags, err := mod.getAllFeatureFlags(ctx, getAllFeatureFlagsArgs{}).Get(ctx)
			if err != nil {
				desc := fmt.Sprintf("Failed to get initial feature flags: %v", err)
				mod.recordChoiceMade(ctx, "ERROR", 0)
				mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", desc, 1, workflowStartTime)
				return &AgentWorkflowResults{Choice: "ERROR", Description: desc, TotalErrors: 1}
			}
			initialFeatureFlags = flags.Flags
		}
		if err := scriptworkflow.SetupAmbientFeatureFlags(ctx, initialFeatureFlags); err != nil {
			desc := fmt.Sprintf("Failed to setup ambient feature flags: %v", err)
			mod.recordChoiceMade(ctx, "ERROR", 0)
			mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", desc, 1, workflowStartTime)
			return &AgentWorkflowResults{Choice: "ERROR", Description: desc, TotalErrors: 1}
		}
		if err := scriptworkflow.RegisterAmbientFeatureFlagQueries(ctx); err != nil {
			desc := fmt.Sprintf("Failed to register ambient feature flag queries: %v", err)
			mod.recordChoiceMade(ctx, "ERROR", 0)
			mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", desc, 1, workflowStartTime)
			return &AgentWorkflowResults{Choice: "ERROR", Description: desc, TotalErrors: 1}
		}
		threadModifiers = append(threadModifiers, scriptrt.WithFunctionHooks(scriptworkflow.CreateAmbientFeatureFlagHook()))
	}
	repl := scriptrt.NewREPLSession(mod.runtime, nil, threadModifiers...)
	execOpts := []scriptrt.REPLExecuteOption{
		scriptrt.WithExtraBuiltin("choose", createChooseBuiltin()),
		scriptrt.WithExtraBuiltin("param", createParamBuiltin(mod.runtime, unwrappedParams)),
	}

	// lastModel/lastEffort capture the most recent successful generateCode
	// call. Capability ladder can swap models across iterations; the last
	// iteration's value is what produced the choice. lastEffort is the
	// requested value (llmclient doesn't currently mutate effort across
	// fallbacks). lastRanAt is the workflow-deterministic timestamp of the
	// most recent successful generateCode return; zero value if no LLM call
	// has succeeded yet.
	var (
		messages             []llm.Message
		currentIteration     int
		lastError            string
		isWaitingForApproval bool
		totalErrors          int
		maxIterations        int
		requireApproval      bool
		msgSeqID             int
		toolSeqID            int
		totalTokensInput     int64
		totalTokensOutput    int64
		lastModel            string
		lastEffort           string
		lastRanAt            time.Time
	)

	agentLabel := args.Label
	if agentLabel == "" {
		agentLabel = "default"
	}

	// Preload tools
	preload := args.Tools
	if remediation != nil {
		preload = remediation.helpers
	}
	if err := mod.preloadTools(repl, preload, execOpts...); err != nil {
		mod.recordChoiceMade(ctx, "ERROR", 0)
		mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", fmt.Sprintf("Failed to preload tools: %v", err), 1, workflowStartTime)
		return &AgentWorkflowResults{Choice: "ERROR", Description: fmt.Sprintf("Failed to preload tools: %v", err), TotalErrors: 1, AgentLabel: agentLabel}
	}

	var err error
	maxIterations, err = mod.config.GetMaxIterations(ctx)
	if err != nil {
		mod.recordChoiceMade(ctx, "ERROR", 0)
		mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", fmt.Sprintf("Failed to get max iterations: %v", err), 1, workflowStartTime)
		return &AgentWorkflowResults{Choice: "ERROR", Description: fmt.Sprintf("Failed to get max iterations: %v", err), TotalErrors: 1, AgentLabel: agentLabel}
	}

	requireApproval, err = mod.config.GetRequireApproval(ctx)
	if err != nil {
		mod.recordChoiceMade(ctx, "ERROR", 0)
		mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", fmt.Sprintf("Failed to get require approval: %v", err), 1, workflowStartTime)
		return &AgentWorkflowResults{Choice: "ERROR", Description: fmt.Sprintf("Failed to get require approval: %v", err), TotalErrors: 1, AgentLabel: agentLabel}
	}

	// Explicit tool approvals remain binding in policy-enabled runs, including when
	// existing runs in the same tenant use the global approval opt-out.
	if args.ExecutionMode != "" {
		requireApproval = true
	}

	if enableIndexing {
		timeoutSeconds := int64(workflowTimeout.Seconds())
		maxIterationsCopy := maxIterations
		requireApprovalCopy := requireApproval
		toolsInfo := make([]ToolInfo, 0, len(args.Tools))
		for _, t := range args.Tools {
			toolsInfo = append(toolsInfo, ToolInfo{Name: t.Name, Description: t.Docstring})
		}

		var debugMetaJSON json.RawMessage
		if len(args.DebugMetadata) > 0 {
			if b, err := json.Marshal(args.DebugMetadata); err == nil {
				debugMetaJSON = b
			}
		}

		mod.indexRun(ctx, indexRunArgs{
			WorkflowID:       wfID,
			RunID:            runID,
			ParentWorkflowID: parentWorkflowID,
			ParentRunID:      parentRunID,
			AgentLabel:       agentLabel,
			InitialPrompt:    args.InitialPrompt,
			Choices:          args.Choices,
			Tools:            toolsInfo,
			DebugMetadata:    debugMetaJSON,
			TimeoutSeconds:   &timeoutSeconds,
			MaxIterations:    &maxIterationsCopy,
			RequireApproval:  &requireApprovalCopy,
			StartedAt:        workflowStartTime,
		}).Get(ctx)
	}

	// Build initial messages
	systemPrompt := mod.buildSystemPromptWithTools(args)
	messages = append(messages, llm.Message{Role: "system", Content: systemPrompt})
	msgSeqID++
	if enableIndexing {
		mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: 0, Role: "system", Content: systemPrompt}).Get(ctx)
	}

	messages = append(messages, llm.Message{Role: "user", Content: args.InitialPrompt})
	msgSeqID++
	if enableIndexing {
		mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: 0, Role: "user", Content: args.InitialPrompt}).Get(ctx)
	}

	// Main loop
	for i := range maxIterations {
		currentIteration = i + 1
		lastError = ""
		workflow.GetLogger(ctx).Info("Agent iteration starting", "iteration", currentIteration)

		// Check remaining time
		urgencyMessage, err := mod.performRemainingTimeCheck(ctx, workflowTimeout, workflowStartTime)
		if err != nil {
			choice := "ERROR"
			if strings.Contains(strings.ToLower(err.Error()), "timed out") || ctx.Err() != nil {
				choice = "TIMEOUT"
			}
			mod.recordChoiceMade(ctx, choice, currentIteration)
			mod.recordCompletion(ctx, enableIndexing, wfID, runID, choice, err.Error(), totalErrors+1, workflowStartTime)
			return &AgentWorkflowResults{
				Choice: choice, Description: err.Error(),
				IterationsToChoice: currentIteration, TotalErrors: totalErrors + 1,
				TokensInput: totalTokensInput, TokensOutput: totalTokensOutput,
				Model: lastModel, EffortLevel: lastEffort, AgentLabel: agentLabel,
			}
		}

		// Generate code from LLM
		result, err := mod.generateCode(ctx, generateCodeArgs{
			Messages:   messages,
			Capability: mod.config.DefaultCapability,
			Model:      mod.config.DefaultModel,
		}).Get(ctx)
		if err != nil {
			lastError = fmt.Sprintf("Code extraction failed: %v", err)
			totalErrors++
			mod.recordIterationError(ctx, "llm_extraction_failed")

			userMsg := "**Code Extraction Failed**\n\n" + responseFormatInstruction
			messages = append(messages, llm.Message{Role: "user", Content: userMsg})
			msgSeqID++
			if enableIndexing {
				mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: currentIteration, Role: "user", Content: userMsg}).Get(ctx)
				mod.updateState(ctx, wfID, runID, currentIteration, false, &lastError)
			}
			continue
		}

		totalTokensInput += int64(result.LLMInputTokens)
		totalTokensOutput += int64(result.LLMOutputTokens)
		lastModel = result.LLMModel
		lastEffort = result.LLMReasoningEffort
		lastRanAt = workflow.Now(ctx)

		// Record assistant message
		assistantMsg := fmt.Sprintf("%s\n```starlark\n%s\n```", result.Reasoning, result.StarlarkCode)
		messages = append(messages, llm.Message{Role: "assistant", Content: assistantMsg})
		msgSeqID++
		if enableIndexing {
			mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: currentIteration, Role: "assistant", Content: assistantMsg}).Get(ctx)
		}

		// Validate code
		toolNames := extractToolNames(args.Tools)
		validateResult, vErr := validateCode(result.StarlarkCode, toolNames, toolsMap, args.Choices)
		if vErr == nil && remediation != nil && validateResult.IsExpression && strings.TrimSpace(result.StarlarkCode) != strings.TrimSpace(validateResult.Expression) {
			vErr = fmt.Errorf("use the exact registered expression for %q", validateResult.Command)
		}
		if vErr == nil && remediation != nil && !validateResult.IsChooseCall {
			tool := toolsMap[validateResult.Command]
			if !tool.ReadOnly && remediation.fixedCalls[tool.Name] == "" && tool.ApprovalTarget == "" {
				vErr = fmt.Errorf("tool %q requires a parent-bound approval target for its composite action", tool.Name)
			}
		}
		if vErr != nil {
			lastError = vErr.Error()
			totalErrors++
			mod.recordIterationError(ctx, "code_validation_failed")

			userMsg := fmt.Sprintf("```console\n%s\n```\n\n%s", vErr.Error(), responseFormatInstruction)
			messages = append(messages, llm.Message{Role: "user", Content: userMsg})
			msgSeqID++
			if enableIndexing {
				mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: currentIteration, Role: "user", Content: userMsg}).Get(ctx)
				mod.updateState(ctx, wfID, runID, currentIteration, false, &lastError)
			}
			continue
		}

		// Keep the legacy signal command sequence available for recorded histories.
		approved := true
		var approvalErr error
		if !validateResult.IsChooseCall {
			if approvalState.ProtocolVersion >= 1 {
				request := ApprovalRequest{ToolName: validateResult.Command, Code: result.StarlarkCode, Iteration: currentIteration}
				needsApproval := callNeedsApproval(validateResult.Command, requireApproval, toolsMap)
				if remediation != nil {
					tool := toolsMap[validateResult.Command]
					needsApproval = tool.ApprovalRequired || (!tool.ReadOnly && (remediation.grant == "" || tool.Name != remediation.grant))
					request.Action = remediation.fixedCalls[tool.Name]
					if request.Action == "" {
						request.Action = tool.Source
						request.Target = tool.ApprovalTarget
					}
				}
				if needsApproval {
					approved, approvalErr = awaitCallApproval(ctx, approvalState, request, deadline)
				}
			} else {
				if callNeedsApproval(validateResult.Command, requireApproval, toolsMap) {
					approvalState.Pending = &ApprovalRequest{ToolName: validateResult.Command, Code: result.StarlarkCode, Iteration: currentIteration}
				}
				approved = mod.handleApproval(ctx, validateResult.Command, requireApproval, toolsMap, &isWaitingForApproval)
				approvalState.Pending = nil
			}
		}
		if approvalState.ProtocolVersion >= 1 {
			if approvalErr == nil {
				approvalErr = callExecutionError(ctx, deadline)
			}
			if approvalErr != nil {
				if ctx.Err() != nil {
					return nil
				}
				choice := "ERROR"
				if !deadline.IsZero() && !workflow.Now(ctx).Before(deadline) {
					choice = "TIMEOUT"
				}
				mod.recordChoiceMade(ctx, choice, currentIteration)
				mod.recordCompletion(ctx, enableIndexing, wfID, runID, choice, approvalErr.Error(), totalErrors+1, workflowStartTime)
				return &AgentWorkflowResults{Choice: choice, Description: approvalErr.Error(), IterationsToChoice: currentIteration, TotalErrors: totalErrors + 1, TokensInput: totalTokensInput, TokensOutput: totalTokensOutput, Model: lastModel, EffortLevel: lastEffort, AgentLabel: agentLabel}
			}
		}
		if !approved {
			lastError = "approval denied"
			totalErrors++
			mod.recordIterationError(ctx, "approval_denied")
			userMsg := "The code was denied. Please try a different approach."
			messages = append(messages, llm.Message{Role: "user", Content: userMsg})
			msgSeqID++
			if enableIndexing {
				mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: currentIteration, Role: "user", Content: userMsg}).Get(ctx)
				mod.updateState(ctx, wfID, runID, currentIteration, false, &lastError)
			}
			continue
		}

		// Execute code
		execStart := workflow.Now(ctx)
		var val starlark.Value
		var output string
		var execErr error

		code := result.StarlarkCode
		if validateResult.IsExpression {
			code = validateResult.Expression
		}
		if remediation != nil && !validateResult.IsChooseCall {
			val, output, execErr = remediation.execute(ctx, deadline, mod, repl, threadModifiers, toolsMap[validateResult.Command], code, execOpts)
		} else {
			val, output, execErr = repl.Execute(code, execOpts...)
		}
		execDuration := int(workflow.Now(ctx).Sub(execStart).Milliseconds())

		// Record tool call
		toolSeqID++
		if enableIndexing {
			toolInput := result.StarlarkCode
			var toolOutput, toolError *string
			if output != "" {
				toolOutput = &output
			} else if val != nil {
				s := val.String()
				toolOutput = &s
			}
			if execErr != nil {
				e := execErr.Error()
				toolError = &e
			}
			mod.indexToolCall(ctx, indexToolCallArgs{
				WorkflowID: wfID, RunID: runID, SequenceID: toolSeqID, Iteration: currentIteration,
				ToolName: validateResult.Command, ToolInput: &toolInput, ToolOutput: toolOutput, Error: toolError, DurationMs: &execDuration,
			}).Get(ctx)
		}

		if execErr != nil {
			lastError = fmt.Sprintf("Code execution failed: %v", execErr)
			totalErrors++
			mod.recordIterationError(ctx, "code_execution_failed")

			userMsg := fmt.Sprintf("**Code Execution Failed**\n\n```console\n%s\n```\n\nPlease fix the error.", execErr.Error())
			messages = append(messages, llm.Message{Role: "user", Content: userMsg})
			msgSeqID++
			if enableIndexing {
				mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: currentIteration, Role: "user", Content: userMsg}).Get(ctx)
				mod.updateState(ctx, wfID, runID, currentIteration, false, &lastError)
			}
			continue
		}

		if choiceResult := extractChoiceFromValue(val); choiceResult != nil {
			workflow.GetLogger(ctx).Info("Agent made final choice", "choice", choiceResult.Choice, "last_ran_at", lastRanAt)
			mod.recordChoiceMade(ctx, choiceResult.Choice, currentIteration)
			mod.recordCompletion(ctx, enableIndexing, wfID, runID, choiceResult.Choice, choiceResult.Description, totalErrors, workflowStartTime)
			gaps, handoff := mod.reflectIfRequested(ctx, args, enableIndexing, wfID, runID, messages, choiceResult.Choice, choiceResult.Description)
			return &AgentWorkflowResults{
				Choice: choiceResult.Choice, Description: choiceResult.Description,
				IterationsToChoice: currentIteration, TotalErrors: totalErrors,
				TokensInput: totalTokensInput, TokensOutput: totalTokensOutput,
				Model: lastModel, EffortLevel: lastEffort, AgentLabel: agentLabel,
				ReflectionGaps: gaps, ReflectionHandoff: handoff,
			}
		}

		// Build follow-up prompt
		if val != nil && output == "" {
			output = val.String()
		}

		followUp := "Based on this result, what would you like to check next? Call another tool or use choose() if ready."
		if currentIteration == maxIterations-1 && urgencyMessage == "" {
			followUp = "This is your final iteration. You must make a choice now using choose(CHOICE, DESCRIPTION)."
		} else if urgencyMessage != "" {
			followUp = urgencyMessage
		}

		var userMsg string
		if output != "" {
			userMsg = fmt.Sprintf("**Execution Output**\n\n```console\n%s\n```\n\n%s", output, followUp)
		} else {
			userMsg = fmt.Sprintf("**Tool executed successfully.**\n\n%s", followUp)
		}
		messages = append(messages, llm.Message{Role: "user", Content: userMsg})
		msgSeqID++
		if enableIndexing {
			mod.indexMessage(ctx, indexMessageArgs{WorkflowID: wfID, RunID: runID, SequenceID: msgSeqID, Iteration: currentIteration, Role: "user", Content: userMsg}).Get(ctx)
			mod.updateState(ctx, wfID, runID, currentIteration, false, nil)
		}
	}

	workflow.GetLogger(ctx).Warn("Agent failed to make choice within max iterations", "last_ran_at", lastRanAt)
	mod.recordMaxIterationsReached(ctx, maxIterations)
	mod.recordChoiceMade(ctx, "ERROR", maxIterations)
	maxIterDesc := "Agent failed to make a choice after maximum iterations"
	mod.recordCompletion(ctx, enableIndexing, wfID, runID, "ERROR", maxIterDesc, totalErrors, workflowStartTime)
	// lets capture if agent has opinions about what gaps and handoff would have been if it had more iterations
	gaps, handoff := mod.reflectIfRequested(ctx, args, enableIndexing, wfID, runID, messages, "ERROR", maxIterDesc)
	return &AgentWorkflowResults{
		Choice: "ERROR", Description: maxIterDesc,
		IterationsToChoice: maxIterations, TotalErrors: totalErrors, MaxIterationsReached: true,
		TokensInput: totalTokensInput, TokensOutput: totalTokensOutput,
		Model: lastModel, EffortLevel: lastEffort, AgentLabel: agentLabel,
		ReflectionGaps: gaps, ReflectionHandoff: handoff,
	}
}

// reflectIfRequested runs the post-choice reflection passes when the caller asked
// for them. It runs after the decision is recorded and is best-effort: a failure
// yields nil and never changes the returned choice.
func (mod *Module) reflectIfRequested(ctx workflow.Context, args AgentWorkflowArgs, enableIndexing bool, wfID, runID string, transcript []llm.Message, choice, description string) (*GapReport, *HandoffPlan) {
	if !args.ReflectGaps && !args.ReflectHandoff {
		return nil, nil
	}
	if workflow.GetVersion(ctx, "agent-reflection", workflow.DefaultVersion, 1) < 1 {
		return nil, nil
	}
	gaps, handoff := mod.runReflection(ctx, transcript, choice, description, args.ReflectGaps, args.ReflectHandoff)
	if rows := reflectionRows(gaps, handoff); enableIndexing && len(rows) > 0 {
		// Best-effort persist:
		mod.indexReflections(ctx, indexReflectionsArgs{WorkflowID: wfID, RunID: runID, Reflections: rows}).Get(ctx)
	}
	return gaps, handoff
}

func (mod *Module) updateState(ctx workflow.Context, wfID, runID string, iteration int, waiting bool, lastErr *string) {
	mod.indexStateUpdate(ctx, indexStateUpdateArgs{
		WorkflowID: wfID, RunID: runID, Iteration: iteration, WaitingForApproval: waiting, LastError: lastErr,
	}).Get(ctx)
}

func (mod *Module) recordCompletion(ctx workflow.Context, enabled bool, wfID, runID, choice, description string, totalErrors int, start time.Time) {
	if !enabled {
		return
	}
	elapsed := elapsedSeconds(start, ctx)
	completedAt := workflow.Now(ctx)
	finalChoice := choice
	finalDesc := description
	errCount := totalErrors

	mod.indexComplete(ctx, indexCompleteArgs{
		WorkflowID: wfID, RunID: runID, Status: mapCompletionStatus(choice),
		CompletedAt: completedAt, ElapsedSeconds: elapsed,
		FinalChoice: &finalChoice, FinalDescription: &finalDesc, TotalErrors: &errCount,
	}).Get(ctx)
}

func mapCompletionStatus(choice string) string {
	switch choice {
	case "ERROR":
		return "ERROR"
	case "TIMEOUT":
		return "TIMED_OUT"
	default:
		return "COMPLETED"
	}
}

func elapsedSeconds(start time.Time, ctx workflow.Context) *int64 {
	secs := int64(workflow.Now(ctx).Sub(start).Seconds())
	return &secs
}

func unwrapDurableValues(args AgentWorkflowArgs) map[string]map[string]any {
	unwrappedParams := make(map[string]map[string]any)
	for module, params := range wfutil.Iterate(args.ToolParams) {
		unwrappedParams[module] = make(map[string]any)
		for key, durableVal := range wfutil.Iterate(params) {
			if durableVal != nil {
				unwrappedParams[module][key] = durableVal.Value
			}
		}
	}
	return unwrappedParams
}

func extractToolNames(tools []RegisteredTool) []string {
	names := make([]string, len(tools))
	for i, tool := range tools {
		names[i] = tool.Name
	}
	return names
}

func (mod *Module) preloadTools(repl *scriptrt.REPLSession, tools []RegisteredTool, execOpts ...scriptrt.REPLExecuteOption) error {
	for _, tool := range tools {
		if tool.ToolType == ToolTypeFunction {
			if _, _, err := repl.Execute(tool.Source, execOpts...); err != nil {
				return fmt.Errorf("failed to load tool %s: %w", tool.Name, err)
			}
		}
	}
	return nil
}

func (mod *Module) handleApproval(ctx workflow.Context, calledTool string, requireApproval bool, toolsMap map[string]*RegisteredTool, waiting *bool) bool {
	needsApproval := requireApproval
	if t, ok := toolsMap[calledTool]; ok && !t.ApprovalRequired {
		needsApproval = false
	}
	if !needsApproval {
		return true
	}

	*waiting = true
	ch := workflow.GetSignalChannel(ctx, approveOrDenySignalName)
	var decision string
	ch.Receive(ctx, &decision)
	*waiting = false

	return decision != "deny"
}

func (mod *Module) buildSystemPromptWithTools(args AgentWorkflowArgs) string {
	var prompt strings.Builder

	prompt.WriteString(`You are the maestro, an automation system capable of safely and reliably executing starlark code blocks. Your goal is
to complete the requested task.

ITERATIVE PROCESS:
1. Think step by step, perform one tool call at a time and decide the next step based on the result.
2. Start with simple tools and work your way up to more complex tools.
3. Examine the result you receive
4. Based on what you learned, decide the next step
5. Use validations to check if node is healthy.
6. Continue until you have enough information to make a decision. 
7. Conclude with choose("CHOICE", "DESCRIPTION") when ready

CRITICAL: Execute EXACTLY ONE tool call per iteration. This incremental approach allows informed decisions based on actual results rather than trying to predict all outcomes in advance.`)

	prompt.WriteString("\n\nAVAILABLE FINAL CHOICES (use choose(CHOICE, DESCRIPTION) when ready):\n")
	for choice, desc := range wfutil.Iterate(args.Choices) {
		fmt.Fprintf(&prompt, "- %s: %s\n", choice, desc)
	}

	prompt.WriteString(`

OUTPUT FORMAT FOR EACH ITERATION:

  - First provide your reasoning explaining what you're doing and why
  - Then provide the Starlark code in a markdown code block with ` + "```starlark" + `
  - Generate valid Starlark code (not Python)
  - Function tools are called without arguments: tool_name()
  - Expression tools must be executed EXACTLY as shown in their documentation
  - Each response should follow this format:
    [Your reasoning here explaining your approach]
    ` + "```starlark" + `
    [Your Starlark code here]
    ` + "```" + `

EXAMPLES:
✓ CORRECT (single tool calls):
  - ssh_connect_test()  # Function tool
  - ssh.execute(param("ctx", "host"), "uptime")  # Expression tool (exact code)
  - choose("HEALTHY", "System is functioning normally")

✗ INCORRECT (multiple tools in one statement):
  - ssh_connect_test() if check_network() else ssh_basic_diag()
  - {"connectivity": ssh_connect_test(), "disk": ssh_disk_health()}
  - choose("CRITICAL" if ssh_disk_health() else "OK", "status")

`)

	if len(args.Tools) > 0 {
		prompt.WriteString(mod.GetAvailableToolsInfo(args.Tools))
	} else {
		prompt.WriteString("No tools are available for this agent workflow. But still make an appropriate choice.\n")
	}

	return prompt.String()
}

func (mod *Module) GetAvailableToolsInfo(tools []RegisteredTool) string {
	if len(tools) == 0 {
		return "# Available Tools\nNo tools are available for this agent workflow.\n"
	}

	var moduleFunctionRefs []scriptrt.ModuleFunctionRef
	for _, tool := range tools {
		if tool.ToolType == ToolTypeExpression && tool.ModuleName != "" {
			moduleFunctionRefs = append(moduleFunctionRefs, scriptrt.ModuleFunctionRef{
				ToolName: tool.Name, ModuleName: tool.ModuleName, FunctionName: tool.FunctionName,
			})
		}
	}

	moduleDocs := scriptrt.GetDocsByModuleFunction(mod.runtime, moduleFunctionRefs)

	var info strings.Builder
	info.WriteString("# Available Tools\n")
	info.WriteString("These are the tools you can use in your Starlark code:\n\n")
	info.WriteString("To use a tool, execute exact code as shown in starlark code block:\n")

	for _, tool := range tools {
		switch tool.ToolType {
		case ToolTypeFunction:
			fmt.Fprintf(&info, "## %s\n%s\n```starlark\n%s()\n```\n\n", tool.Name, tool.Docstring, tool.Name)
		case ToolTypeExpression:
			docstring := tool.Docstring
			if moduleDoc, ok := moduleDocs[tool.Name]; ok && moduleDoc != "" {
				if docstring != "" {
					docstring = fmt.Sprintf("%s. %s", docstring, moduleDoc)
				} else {
					docstring = moduleDoc
				}
			}
			if docstring == "" {
				docstring = fmt.Sprintf("Execute %s.%s", tool.ModuleName, tool.FunctionName)
			}
			fmt.Fprintf(&info, "## %s\n%s\n```starlark\n%s\n```\n\n", tool.Name, docstring, tool.Source)
		default:
			fmt.Fprintf(&info, "## %s\n%s\n\n", tool.Name, tool.Docstring)
		}
	}

	return info.String()
}

func (mod *Module) recordIterationError(ctx workflow.Context, errorType string) {
	if mod.metrics != nil {
		mod.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
			CounterName: MetricAgentIterationErrorsTotal, IncrementValue: 1,
			AttributeValues: map[string]string{"error_type": errorType},
		})
	}
}

func (mod *Module) recordChoiceMade(ctx workflow.Context, choice string, iterations int) {
	if mod.metrics != nil {
		mod.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
			CounterName: MetricAgentChoiceMadeTotal, IncrementValue: 1,
			AttributeValues: map[string]string{"choice": choice},
		})
		mod.metrics.RecordFloatHistogramFromWorkflow(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName: MetricAgentIterationsToChoiceHistogram, Value: float64(iterations),
			AttributeValues: map[string]string{"choice": choice},
		})
		if choice == "ERROR" {
			mod.recordIterationError(ctx, "workflow_error")
		}
	}
}

func (mod *Module) recordMaxIterationsReached(ctx workflow.Context, maxIterations int) {
	if mod.metrics != nil {
		mod.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
			CounterName: MetricAgentMaxIterationsReachedTotal, IncrementValue: 1,
		})
		mod.recordChoiceMade(ctx, "HELP", maxIterations)
	}
}
