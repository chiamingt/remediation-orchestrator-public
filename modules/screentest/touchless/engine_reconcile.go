// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The fetch-and-judge steps behind the reconcile spine, correcting placement
// drift and reporting what could not be corrected
package touchless

import (
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"
)

// reconcileBatchLabel keys the reconcile pass's own action_failed condition,
// since its plan spans groups and cannot key on any one group's label
const reconcileBatchLabel = engineLabelMarker + "reconcile"

// movesBlockedLabel keys the pipeline's one moves_blocked notice, which no
// group owns
const movesBlockedLabel = engineLabelMarker + "moves"

// moveBatchLabel keys the phase's one move_failed condition, since a chunk-wide
// move failure fails groups that share one cause and one notice serves them all
const moveBatchLabel = engineLabelMarker + "move"

// reconcilePlacement corrects the placement drift the readiness gate could
// only hold on. One batch: reconciliation is one concern, and a partial
// reconcile retries whole next tick
func (m *Module) reconcilePlacement(
	ctx workflow.Context,
	tick *TickContext,
	phase phaseSpec,
	discovered *DiscoverResult,
) (*ReconcileResult, []NotificationCondition, error) {
	if err := requireOwnHandle("reconciliation", phase, tick, discovered); err != nil {
		return nil, nil, err
	}
	if tick.pipelineRunID < 1 && !tick.dryRun {
		return nil, nil, fmt.Errorf("phase %s reconciliation got pipeline run id %d; refusing a producer bug", phase.Name, tick.pipelineRunID)
	}

	census, err := m.phaseOccupants(ctx, tick, phase, discovered)
	if err != nil {
		return nil, nil, err
	}
	markedRefs, marked, err := m.markedNodes(ctx, tick, discovered, census)
	if err != nil {
		return nil, nil, err
	}
	strays, err := m.reconcileStrays(ctx, tick, phase, discovered, census, marked)
	if err != nil {
		return nil, nil, err
	}
	route, err := failureRouteRole(tick.spec, phase)
	if err != nil {
		return nil, nil, err
	}
	markedPass, err := m.reconcileMarked(ctx, tick, phase, route, census, markedRefs, marked)
	if err != nil {
		return nil, nil, err
	}

	result := &ReconcileResult{
		Moved: append(markedPass.moved, strays.moved...),
		Held:  strays.held,
	}
	var actions []PlannedAction
	actions = append(actions, markedPass.actions...)
	actions = append(actions, strays.actions...)
	conditions := strays.conditions

	actions, err = m.thinRestatedRecords(ctx, tick, coalesceEffects(actions))
	if err != nil {
		return nil, nil, err
	}
	if err := validatePlan(actions); err != nil {
		return nil, nil, err
	}
	result.Actions = actions
	// an empty plan has nothing to run, so action_failed — raised only when
	// a run fails — has nothing to raise either
	if !tick.dryRun && len(actions) > 0 {
		// an effect failure comes back as result data, not a Go error: erroring
		// here would drop the conditions this pass still owes the flush
		report, runErr := tick.exec.run(ctx, tick.scope, tick.pipelineRunID, actions)
		failed := failedActionFrom(actions, report, runErr)
		if failed != nil {
			result.Errors = append(result.Errors, fmt.Sprintf("reconcile %s placement: %v", phase.Name, runErr))
			conditions = append(conditions, failed.condition(phase.Name, reconcileBatchLabel))
		}
		conditions = append(conditions, clearMovesBlocked(tick, phase.Name, report.Performed, failed)...)
		m.observeReconcileMetrics(ctx, tick, phase, report, runErr != nil, result)
	}
	logged := tick.loggedPhase(phase.Name)
	logged.reconciled = result
	logged.conditions = append(logged.conditions, conditions...)
	return result, conditions, nil
}

// observeReconcileMetrics reports the pass's effects and verdict; a failed
// increment joins the result's errors instead of stopping the pipeline,
// since observation must never do that
func (m *Module) observeReconcileMetrics(ctx workflow.Context, tick *TickContext, phase phaseSpec, report *runReport, degraded bool, result *ReconcileResult) {
	increment := func(name string, labels map[string]string) {
		if err := tick.deps.Metrics.Increment(ctx, name, labels); err != nil {
			result.Errors = append(result.Errors, err.Error())
		}
	}
	count := func(actions []PlannedAction, outcome string) {
		for _, action := range actions {
			// placement corrections only: records already surface through the
			// projection, and reconcile plans no launches
			if !placementEffects[action.Kind] {
				continue
			}
			for range action.Nodes {
				increment("touchless_reconcile_actions", map[string]string{
					"phase": string(phase.Name), "action": strings.ToLower(string(action.Kind)), "outcome": outcome,
				})
			}
		}
	}
	count(report.Performed, "performed")
	failed := make([]PlannedAction, 0, len(report.Failed))
	for _, failure := range report.Failed {
		failed = append(failed, failure.action)
	}
	count(failed, "failed")
	verdict := "ok"
	if degraded {
		verdict = "degraded"
	}
	increment("touchless_reconcile_ticks", map[string]string{"phase": string(phase.Name), "outcome": verdict})
}
