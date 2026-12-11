// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"
)

const (
	approvalStateQueryName      = "agent-approval-state"
	approveCallSignalName       = "approve-deny-call"
	agentCallApprovalVersionKey = "agent-call-approval"
)

// ApprovalState exposes the live approval protocol and a proposal only while awaiting a decision.
type ApprovalState struct {
	ProtocolVersion int              `json:"protocol_version"`
	Pending         *ApprovalRequest `json:"pending"`
}

// ApprovalRequest binds a decision to one proposal, including repeated proposals with identical code.
type ApprovalRequest struct {
	Action    string `json:"action,omitempty"`
	Target    string `json:"target,omitempty"`
	CallID    string `json:"call_id"`
	ToolName  string `json:"tool_name"`
	Code      string `json:"code"`
	Iteration int    `json:"iteration"`
}

// ApprovalDecision authorizes or rejects only the proposal identified by CallID.
type ApprovalDecision struct {
	CallID   string `json:"call_id"`
	Decision string `json:"decision"`
}

func callNeedsApproval(calledTool string, requireApproval bool, tools map[string]*RegisteredTool) bool {
	if tool, ok := tools[calledTool]; ok && !tool.ApprovalRequired {
		return false
	}
	return requireApproval
}

func callExecutionError(ctx workflow.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !deadline.IsZero() && !workflow.Now(ctx).Before(deadline) {
		return fmt.Errorf("workflow timed out")
	}
	return nil
}

func awaitCallApproval(ctx workflow.Context, state *ApprovalState, request ApprovalRequest, deadline time.Time) (bool, error) {
	if err := callExecutionError(ctx, deadline); err != nil {
		return false, err
	}
	channel := workflow.GetSignalChannel(ctx, approveCallSignalName)
	// Votes queued before this proposal cannot authorize it.
	var raw json.RawMessage
	for channel.ReceiveAsync(&raw) {
	}
	if err := workflow.SideEffect(ctx, func(workflow.Context) any { return uuid.NewString() }).Get(&request.CallID); err != nil {
		return false, fmt.Errorf("create approval call ID: %w", err)
	}
	state.Pending = &request
	defer func() { state.Pending = nil }()
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()
	var timer workflow.Future
	if !deadline.IsZero() {
		timer = workflow.NewTimer(timerCtx, deadline.Sub(workflow.Now(ctx)))
	}
	for {
		if err := callExecutionError(ctx, deadline); err != nil {
			return false, err
		}
		var vote ApprovalDecision
		valid := false
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
		selector.AddReceive(channel, func(ch workflow.ReceiveChannel, _ bool) {
			var payload json.RawMessage
			// A corrupt payload can be dropped by the converter; never block past this selector.
			if !ch.ReceiveAsync(&payload) {
				return
			}
			if json.Unmarshal(payload, &vote) == nil && vote.CallID == request.CallID && (vote.Decision == "approve" || vote.Decision == "deny") {
				valid = true
			}
		})
		if timer != nil {
			selector.AddFuture(timer, func(workflow.Future) {})
		}
		selector.Select(ctx)
		// The configured deadline and cancellation take precedence over a simultaneous vote.
		if err := callExecutionError(ctx, deadline); err != nil {
			return false, err
		}
		if valid {
			return vote.Decision == "approve", nil
		}
	}
}
