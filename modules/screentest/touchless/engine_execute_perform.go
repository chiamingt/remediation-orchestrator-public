// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Finalizing and performing the tick's batches: pre-effect validation, execution, threshold-override consumption, condition derivation, and metrics
package touchless

import (
	"fmt"
	"maps"
	"slices"

	"go.temporal.io/sdk/workflow"
)

// stampTickLaunchTags appends the tick's operator-set config stamps to every
// launch after planning: plans stay cluster-portable, and a dry run's Actions
// show exactly what a live tick would stamp
func stampTickLaunchTags(actions []PlannedAction, tags []string) []PlannedAction {
	if len(tags) == 0 {
		return actions
	}
	stamped := slices.Clone(actions)
	for i := range stamped {
		if stamped[i].Kind != ActionLaunch {
			continue
		}
		stamped[i].RunTags = append(slices.Clone(stamped[i].RunTags), tags...)
	}
	return stamped
}

// finalizeBatches validates the whole tick's plan before any group's effects
// run; one pre-effect stories read and one hold fold serve every batch,
// since nothing has performed yet
func (t *tickRun) finalizeBatches(ctx workflow.Context) error {
	if err := t.enterStage(stageFinalizeBatches); err != nil {
		return err
	}
	batchActions := make([][]PlannedAction, len(t.batches))
	for i, batch := range t.batches {
		batchActions[i] = batch.actions
	}
	thinned, err := t.m.thinRestatedBatches(ctx, t.tick, batchActions)
	if err != nil {
		return err
	}
	for i := range t.batches {
		t.batches[i].actions = stampTickLaunchTags(thinned[i], t.tick.launchTags)
		if err := validatePlan(t.batches[i].actions); err != nil {
			return err
		}
		t.outcome.Actions = append(t.outcome.Actions, t.batches[i].actions...)
	}
	return nil
}

// pendingReceipts is one batch's execution result plus its not-yet-thinned
// launch receipts, held between the effects pass and the shared thinning
// read so a per-batch receipt failure still only marks its own batch
type pendingReceipts struct {
	execution  GroupExecution
	receipts   []PlannedAction
	receiptErr error
}

// runBatchActions performs every batch the way exec.run does, except that the
// batches' moves go out together: each round runs every batch up to its next
// move, sends those moves as one placement call, and continues each batch whose
// move landed. A batch stops at its own failure and leaves the others running
func (t *tickRun) runBatchActions(ctx workflow.Context) ([]*runReport, []error) {
	exec := t.tick.exec
	reports := make([]*runReport, len(t.batches))
	errs := make([]error, len(t.batches))
	rest := make([][]PlannedAction, len(t.batches))
	for i, batch := range t.batches {
		reports[i] = &runReport{Performed: make([]PlannedAction, 0, len(batch.actions))}
		// validate the whole batch as one and skip all of it if any step is
		// invalid; otherwise the batch could run partway before reaching that step
		if validatePlan(batch.actions) != nil {
			reports[i], errs[i] = exec.run(ctx, t.tick.scope, t.tick.pipelineRunID, batch.actions)
			continue
		}
		rest[i] = batch.actions
	}
	t.recordObservations(ctx, reports, errs, rest)
	// after the observations, so a batch whose observation failed sends no launch
	launches, owners := t.takeLaunches(reports, errs, rest)
	for {
		var movers []int
		var requests []moveRequest
		var moves []PlannedAction
		for i := range rest {
			if len(rest[i]) == 0 {
				continue
			}
			at := slices.IndexFunc(rest[i], func(a PlannedAction) bool { return a.Kind == ActionMove })
			if at < 0 {
				at = len(rest[i])
			}
			part, err := exec.run(ctx, t.tick.scope, t.tick.pipelineRunID, rest[i][:at])
			mergeReport(reports[i], part)
			if err != nil {
				reports[i].Skipped = append(reports[i].Skipped, rest[i][at:]...)
				errs[i], rest[i] = err, nil
				continue
			}
			if at == len(rest[i]) {
				rest[i] = nil
				continue
			}
			move := rest[i][at]
			rest[i] = rest[i][at+1:]
			movers = append(movers, i)
			moves = append(moves, move)
			requests = append(requests, moveRequest{Hostnames: hostnamesOf(move.Nodes), ToRole: move.ToRole, Reason: move.Reason})
		}
		// round 1, after every batch's records and resets and before its first
		// move
		if len(launches) > 0 {
			exec.launchAll(ctx, t.tick.scope, launches, owners, reports, errs)
			launches = nil
		}
		if len(movers) == 0 {
			return reports, errs
		}
		results := exec.moveGroups(ctx, requests)
		for k, i := range movers {
			move := moves[k]
			if effectErr := moveEffectError(requests[k], results[k]); effectErr != nil {
				failure := &actionFailure{action: move, cause: effectErr}
				reports[i].Failed = append(reports[i].Failed, *failure)
				reports[i].Skipped = append(reports[i].Skipped, rest[i]...)
				errs[i], rest[i] = failure, nil
				continue
			}
			reports[i].Performed = append(reports[i].Performed, move)
		}
	}
}

// takeLaunches lifts every batch's launches out for the phase's one launch
// call, answering which batch each belongs to. A batch that mixes launches
// with other actions is refused whole, since sending its launches early would
// run them out of the order they were planned in. Launches that disagree on
// their stagger are refused too, because one call paces at one stagger
func (t *tickRun) takeLaunches(reports []*runReport, errs []error, rest [][]PlannedAction) (launches []PlannedAction, owners []int) {
	isLaunch := func(a PlannedAction) bool { return a.Kind == ActionLaunch }
	for i := range rest {
		if !slices.ContainsFunc(rest[i], isLaunch) {
			continue
		}
		if slices.ContainsFunc(rest[i], func(a PlannedAction) bool { return !isLaunch(a) }) {
			reports[i].Skipped = append(reports[i].Skipped, rest[i]...)
			errs[i], rest[i] = fmt.Errorf("batch %s has non-launch actions; refusing a producer bug", t.batches[i].label), nil
			continue
		}
		launches = append(launches, rest[i]...)
		for range rest[i] {
			owners = append(owners, i)
		}
		rest[i] = nil
	}
	if slices.ContainsFunc(launches, func(a PlannedAction) bool { return a.StaggerSeconds != launches[0].StaggerSeconds }) {
		err := fmt.Errorf("phase %s launches carry differing staggers; refusing a producer bug", t.phase.Name)
		for k, i := range owners {
			reports[i].Skipped = append(reports[i].Skipped, launches[k])
			errs[i] = err
		}
		return nil, nil
	}
	return launches, owners
}

// recordObservations writes every batch's leading records, the ones planned
// before the batch's first effect, in one call, so each observation lands
// before any effect runs. A batch whose record failed stays unperformed, the
// way a failed flush in front of its first effect leaves it; the other
// batches' records and effects proceed
func (t *tickRun) recordObservations(ctx workflow.Context, reports []*runReport, errs []error, rest [][]PlannedAction) {
	leading := make([][]PlannedAction, len(rest))
	for i := range rest {
		n := 0
		for n < len(rest[i]) && rest[i][n].Kind == ActionRecord {
			n++
		}
		leading[i], rest[i] = rest[i][:n], rest[i][n:]
	}
	failures := t.recordPerBatch(ctx, leading)
	for i := range leading {
		if len(leading[i]) == 0 {
			continue
		}
		if failures[i] == nil {
			reports[i].Performed = append(reports[i].Performed, leading[i]...)
			continue
		}
		reports[i].failRecords(leading[i], failures[i])
		reports[i].Skipped = append(reports[i].Skipped, rest[i]...)
		errs[i], rest[i] = failures[i], nil
	}
}

// failRecords fails each record with the same cause: a record write that
// errored may have landed in part of its nodes, so its records are failed,
// never skipped
func (r *runReport) failRecords(records []PlannedAction, cause error) {
	for _, record := range records {
		r.Failed = append(r.Failed, actionFailure{action: record, cause: cause})
	}
}

// recordPerBatch sends every batch's records in one call, so a phase pays one
// write instead of one per group, and still answers each batch's failure
// apart, nil for a batch whose records all landed, so one group's failure does
// not fail the others
func (t *tickRun) recordPerBatch(ctx workflow.Context, perBatch [][]PlannedAction) []error {
	var all []PlannedAction
	var owner []int
	for i, records := range perBatch {
		all = append(all, records...)
		for range records {
			owner = append(owner, i)
		}
	}
	failures := make([]error, len(perBatch))
	if len(all) == 0 {
		return failures
	}
	errs := t.tick.deps.Recorder.RecordTransitionsEach(ctx, t.tick.pipelineRunID, all)
	if len(errs) != len(all) {
		// no answer can be attributed to its record, so every batch that sent one fails
		err := fmt.Errorf("recorder answered %d errors for %d records; refusing a producer bug", len(errs), len(all))
		for i, records := range perBatch {
			if len(records) > 0 {
				failures[i] = err
			}
		}
		return failures
	}
	for at, err := range errs {
		if err != nil && failures[owner[at]] == nil {
			failures[owner[at]] = fmt.Errorf("record %d transitions: %w", len(perBatch[owner[at]]), err)
		}
	}
	return failures
}

// moveGroups sends the requests to placement and answers one result each; an
// answer of any other length fails every request, since no result could be
// attributed to its request
func moveGroups(ctx workflow.Context, placement PlacementCapability, requests []moveRequest) []moveResult {
	results := placement.MoveGroups(ctx, requests)
	if len(results) == len(requests) {
		return results
	}
	answered := len(results)
	results = make([]moveResult, len(requests))
	for i := range results {
		results[i].Err = fmt.Errorf("placement answered %d results for %d move requests; refusing a producer bug", answered, len(requests))
	}
	return results
}

// moveEffectError is the failure a request's result makes of its move, nil when it landed
func moveEffectError(request moveRequest, result moveResult) error {
	if result.Err != nil {
		return fmt.Errorf("move %d nodes to role %s: %w", len(request.Hostnames), request.ToRole, result.Err)
	}
	return rejectionFor("move", result.Outcome)
}

// mergeReport appends one piece's results to its batch's report
func mergeReport(dst, src *runReport) {
	dst.Performed = append(dst.Performed, src.Performed...)
	dst.Launches = append(dst.Launches, src.Launches...)
	dst.Failed = append(dst.Failed, src.Failed...)
	dst.Skipped = append(dst.Skipped, src.Skipped...)
}

// a failed group is collected, not returned: the next tick retries it and every other group still runs
func (t *tickRun) performBatches(ctx workflow.Context) error {
	if err := t.enterStage(stagePerformBatches); err != nil {
		return err
	}
	reports, runErrs := t.runBatchActions(ctx)
	pending := t.collectExecutions(reports, runErrs)
	receipts, receiptErrs := t.prepareReceipts(ctx, pending)
	t.writeReceipts(ctx, pending, receipts, receiptErrs)
	return nil
}

// collectExecutions turns each batch's run into its execution and pending
// receipts, and folds its launches into the tick's outcome and refusals
func (t *tickRun) collectExecutions(reports []*runReport, runErrs []error) []pendingReceipts {
	pending := make([]pendingReceipts, len(t.batches))
	for i, batch := range t.batches {
		report, runErr := reports[i], runErrs[i]
		execution := GroupExecution{Batch: batch.label, Performed: report.Performed, Skipped: report.Skipped}
		if runErr != nil {
			t.markFailed(batch)
			t.failures = append(t.failures, fmt.Errorf("group %s: %w", batch.label, runErr))
			execution.Failed = failedActionFrom(batch.actions, report, runErr)
		}
		receipts, receiptErr := planLaunchReceipts(report.Launches)
		pending[i] = pendingReceipts{execution: execution, receipts: receipts, receiptErr: receiptErr}
		for _, launch := range report.Launches {
			t.outcome.Launched = append(t.outcome.Launched, launch.Outcome.Launched...)
			if launch.Outcome.Unknown {
				t.unknownLaunchCount++
			}
			if !launch.Outcome.IsRefused {
				continue
			}
			t.refusedLaunchCount++
			// a pair's refusal lands on each member group: pair labels change
			// with rotation, and a condition key that never re-derives could
			// never clear
			for _, memberGroup := range batch.groups {
				g := t.group(memberGroup)
				g.refused = append(g.refused, launch.Outcome.Blocked...)
				if g.refusalReason == "" {
					g.refusalReason = launch.Outcome.Reason
				}
			}
		}
	}
	return pending
}

// prepareReceipts thins and validates every batch's receipts, answering each
// batch's receipts and its error. One read backs every batch's receipts this
// tick, taken once every batch's own effects already ran, rather than once per
// batch
func (t *tickRun) prepareReceipts(ctx workflow.Context, pending []pendingReceipts) ([][]PlannedAction, []error) {
	rawReceipts := make([][]PlannedAction, len(pending))
	for i, p := range pending {
		rawReceipts[i] = p.receipts
	}
	thinned, thinErr := t.m.thinRestatedBatches(ctx, t.tick, rawReceipts)
	finalReceipts := make([][]PlannedAction, len(pending))
	receiptErrs := make([]error, len(pending))
	for i, p := range pending {
		receiptErr := p.receiptErr
		receipts := p.receipts
		// only a batch that actually fed the shared read takes its error: a
		// batch with nothing to thin never touched the read that failed
		if receiptErr == nil && len(receipts) > 0 {
			receiptErr = thinErr
			if thinErr == nil {
				receipts = thinned[i]
			}
		}
		if receiptErr == nil {
			// a malformed receipts plan attributes as an action failure,
			// never a bare error
			receiptErr = validatePlan(receipts)
		}
		finalReceipts[i], receiptErrs[i] = receipts, receiptErr
	}
	return finalReceipts, receiptErrs
}

// writeReceipts writes the prepared receipts and appends every batch's
// execution to the outcome. Every batch's effects already ran, so one write
// carries every receipt whose effect succeeded and a batch whose receipt
// failed is the only one marked
func (t *tickRun) writeReceipts(ctx workflow.Context, pending []pendingReceipts, finalReceipts [][]PlannedAction, receiptErrs []error) {
	landing := make([][]PlannedAction, len(pending))
	for i := range pending {
		if receiptErrs[i] == nil {
			landing[i] = finalReceipts[i]
		}
	}
	writeErrs := t.recordPerBatch(ctx, landing)
	for i, p := range pending {
		execution, receipts := p.execution, finalReceipts[i]
		receiptErr := receiptErrs[i]
		var receiptReport *runReport
		if receiptErr == nil && writeErrs[i] != nil {
			receiptErr = writeErrs[i]
			receiptReport = &runReport{}
			receiptReport.failRecords(receipts, receiptErr)
		}
		if receiptErr != nil {
			t.failReceipts(i, &execution, receipts, receiptReport, receiptErr)
		}
		t.outcome.Executions = append(t.outcome.Executions, execution)
	}
}

// failReceipts marks the batch whose receipts never landed: it stays dirty for
// threshold-override consumption and clears
func (t *tickRun) failReceipts(i int, execution *GroupExecution, receipts []PlannedAction, receiptReport *runReport, receiptErr error) {
	t.markFailed(t.batches[i])
	t.failures = append(t.failures, fmt.Errorf("group %s receipts: %w", t.batches[i].label, receiptErr))
	if execution.Failed == nil {
		// the dirty batch must reach its raise: an execution with no
		// attributed failure derives an empty action_failed — a clear
		attribution := receipts
		if len(attribution) == 0 {
			attribution = t.batches[i].actions
		}
		execution.Failed = failedActionFrom(attribution, receiptReport, receiptErr)
	}
}

// consumeThresholdOverrides marks each override used only once its own
// group's batch fully graduated with no failure recorded against that
// group — anything less leaves no durable trace of the pass the override
// paid for
func (t *tickRun) consumeThresholdOverrides(ctx workflow.Context, selected *SelectResult) error {
	if err := t.enterStage(stageConsumeThresholdOverrides); err != nil {
		return err
	}
	var consumedIDs []int64
	for _, group := range selected.Ready {
		if !t.group(group.Group).allGraduated || t.group(group.Group).failed {
			continue
		}
		if override, hasOverride := selected.thresholdOverridesByGroup[group.Group]; hasOverride {
			consumedIDs = append(consumedIDs, override.ID)
		}
	}
	if len(consumedIDs) > 0 {
		if err := t.tick.deps.OperatorInputs.ConsumeThresholdOverrides(ctx, t.tick.scope, consumedIDs); err != nil {
			t.failures = append(t.failures, err)
		}
	}
	return nil
}

// An effect failure's visible half is a condition, not a record: the next
// tick replans the effect, so a story row per retry would alternate with the
// evidence record it interrupts. Skipped actions surface nothing — nothing
// happened to their nodes
func (t *tickRun) deriveTickConditions(selected *SelectResult) error {
	if err := t.enterStage(stageTickConditions); err != nil {
		return err
	}
	if len(t.outcome.Executions) != len(t.batches) {
		return fmt.Errorf("tick has %d executions for %d batches; refusing a producer bug", len(t.outcome.Executions), len(t.batches))
	}
	// executions pair one-to-one with batches, in order, so an execution's
	// index is its batch. A failed move raises once for the whole phase, since
	// a chunk-wide failure fails every group alike; every other failure raises
	// data-only action_failed per group, which nothing ever clears
	var stranded []strandedMove
	for i, execution := range t.outcome.Executions {
		t.conditions = append(t.conditions, clearMovesBlocked(t.tick, t.phase.Name, execution.Performed, execution.Failed)...)
		if execution.Failed == nil {
			continue
		}
		keys := t.batches[i].conditionKeys()
		if execution.Failed.raisesMoveFailed() {
			stranded = append(stranded, strandedMove{groups: keys, failed: execution.Failed})
			continue
		}
		for _, memberGroup := range keys {
			t.conditions = append(t.conditions, execution.Failed.condition(t.phase.Name, memberGroup))
		}
	}
	if len(stranded) > 0 {
		t.conditions = append(t.conditions, moveFailedCondition(t.phase.Name, stranded, t.tick.memo.standing))
	}
	// launch_refused is data-only: it is worth raising for the record, but
	// data-only never stands, so there is nothing for a clear to resolve
	for _, group := range selected.Ready {
		if g := t.group(group.Group); len(g.refused) > 0 {
			t.conditions = append(t.conditions, raiseCondition(conditionLaunchRefused, t.phase.Name, group.Group, g.refused, g.refusalReason))
		}
	}
	t.raiseFailureCap()
	return nil
}

// raiseFailureCap raises failure_cap_exceeded, data-only like graduation_held:
// routed exhaustion is news about nodes that already left this tick, never
// clearing. The judge stage decides it, so a dry tick raises it too
func (t *tickRun) raiseFailureCap() {
	for _, group := range slices.Sorted(maps.Keys(t.groups)) {
		if len(t.groups[group].routedAtCap) == 0 {
			continue
		}
		routed := slices.Sorted(slices.Values(t.groups[group].routedAtCap))
		t.conditions = append(t.conditions, raiseCondition(conditionFailureCapExceeded, t.phase.Name, group, routed,
			fmt.Sprintf("%s attempts exhausted; the failure cap routed these nodes away for repair", t.phase.Name)))
	}
}

// decideMovedFitness asks for one fitness decision per domain the tick moved
// nodes out of through the terminal role, when the phase names a policy. A
// domain moving over several ticks gets a decision on each, every one judging
// the whole domain as it stands then. A failed decision is collected, never
// raised: the move already landed, and the decision only records it. It is
// lost, since nothing asks again until more of the domain's nodes move
func (t *tickRun) decideMovedFitness(ctx workflow.Context) error {
	if err := t.enterStage(stageDecideFitness); err != nil {
		return err
	}
	policy := t.phase.OnPassFitnessPolicy
	if policy == nil {
		return nil
	}
	var performed []PlannedAction
	for _, execution := range t.outcome.Executions {
		performed = append(performed, execution.Performed...)
	}
	domains, movedErr := movedDomains(t.phase, performed)
	if movedErr != nil {
		t.failures = append(t.failures, fmt.Errorf("phase %s fitness decisions: %w", t.phase.Name, movedErr))
		return nil
	}
	lost := func(domain string, err error) {
		t.failures = append(t.failures, fmt.Errorf("phase %s fitness decision for domain %s is lost, and nothing asks again until more of its nodes move: %w", t.phase.Name, domain, err))
	}
	for _, domain := range domains {
		// the members were read before the moves, so they still hold the
		// nodes this tick moved alongside every other node of the domain
		hostnames := t.members.inGroup(domain)
		members := make([]NodeRef, 0, len(hostnames))
		for _, hostname := range hostnames {
			members = append(members, t.members.refs[hostname])
		}
		subject, subjectErr := domainFitnessSubject(domain, members)
		if subjectErr != nil {
			lost(domain, subjectErr)
			continue
		}
		recordID, verdict, decideErr := t.tick.deps.Fitness.DecideFitness(ctx, *policy, subject)
		if decideErr != nil {
			lost(domain, decideErr)
			continue
		}
		t.outcome.FitnessDecisions = append(t.outcome.FitnessDecisions, DomainFitness{Domain: domain, RecordID: recordID, Verdict: verdict})
	}
	return nil
}

// a failed increment joins the collected failures: counters are observations, and observation must never stop the pipeline
func (t *tickRun) observeTickMetrics(ctx workflow.Context) {
	increment := func(name string, labels map[string]string) {
		if err := t.tick.deps.Metrics.Increment(ctx, name, labels); err != nil {
			t.failures = append(t.failures, err)
		}
	}
	phaseLabel := map[string]string{"phase": string(t.phase.Name)}
	for _, execution := range t.outcome.Executions {
		for _, action := range execution.Performed {
			switch action.Kind {
			case ActionLaunch:
				increment("touchless_launches_performed", phaseLabel)
			case ActionRecord:
				increment("touchless_records_written", phaseLabel)
			}
		}
	}
	// launch_refused is data-only and never stands, so this counter is the
	// only durable signal a refusal leaves: one increment per refused
	// launch, not per member group its raise fans out to
	for i := 0; i < t.refusedLaunchCount; i++ {
		increment("touchless_launches_refused", phaseLabel)
	}
	// a start that may have happened is neither performed nor refused, so
	// only this counter shows how often a phase launched blind
	for i := 0; i < t.unknownLaunchCount; i++ {
		increment("touchless_launches_unknown", phaseLabel)
	}
	// node movement at the phase boundary: Increment always adds exactly
	// one and takes no count, so one node's transition needs its own call;
	// passes toward their graduation target, exhausted evidence toward the
	// failure destination
	for range t.outcome.Graduated {
		increment("touchless_node_transitions", map[string]string{
			"phase": string(t.phase.Name), "result": "passed", "destination": t.phase.destinationRoleOnPass(),
		})
	}
	for _, hostname := range slices.Sorted(maps.Keys(t.outcome.RoutedOut)) {
		increment("touchless_node_transitions", map[string]string{
			"phase": string(t.phase.Name), "result": "failed", "destination": t.outcome.RoutedOut[hostname],
		})
	}
	verdict := "ok"
	if len(t.failures) > 0 {
		verdict = "degraded"
	}
	increment("touchless_phase_ticks", map[string]string{"phase": string(t.phase.Name), "outcome": verdict})
}
