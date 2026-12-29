// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The launch planner: whether a ready group dispatches its phase's test this
// tick, on whom, with what floor — and the receipts outcomes earn. Pure —
// cohort rules in, actions out
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// parkRecord is every parked member's record: next step stays the phase, so
// the node stays visible where it parked until an operator's review or reset
func parkRecord(phase phaseSpec, nodes []NodeRef, shape recordShape) PlannedAction {
	record := newRecordAction(phase.Name, nodes, shape.transition, shape.status, pipeline.ReasonCodeNone, shape.reason)
	record.NextPhase = phase.Name
	return record
}

func canceledParkRecord(phase phaseSpec, node NodeRef) PlannedAction {
	return parkRecord(phase, []NodeRef{node}, recordShape{pipeline.NodeTransitionPhaseCanceled, pipeline.PhaseStatusCanceled, "run canceled, awaiting operator review"})
}

// planPhaseLaunches decides one ready group's dispatches. The cohort is the
// grouping unit whole: a retrying member launches with its passed peers
// beside it, because a multi-node test certifies the set, not the member.
// Members whose evidence is settled leave the cohort — routing owns the
// exhausted, review owns the canceled — and a canceled member's park is
// recorded here because this is the layer that decides it launches no more.
// The park raises no condition of its own: the gate's review names it. An
// unrouted park suppresses launches only — observations still return, since a
// withheld group's evidence still needs recording
func planPhaseLaunches(phase phaseSpec, group string, snapshots []nodePhaseSnapshot, read testRead, quorum int, verdicts map[string]memberVerdict) (observations, launches []PlannedAction, err error) {
	if group == "" {
		return nil, nil, fmt.Errorf("phase %s launch planning got no group label; refusing a producer bug", phase.Name)
	}
	if quorum < 1 {
		return nil, nil, fmt.Errorf("phase %s launch planning got quorum %d; refusing a producer bug", phase.Name, quorum)
	}

	var actions []PlannedAction
	heldForReview := false
	cohort := make([]NodeRef, 0, len(snapshots))
	// first launches stay plain: attempt one with no prior runs is the ordinary story
	launchReasons := map[string]string{}
	var accompanying, dueHostnames []string
	due := 0
	coming := false
	for _, snapshot := range snapshots {
		decided := snapshot.Disposition
		verdict, judged := verdicts[snapshot.Hostname]
		if !judged {
			return nil, nil, fmt.Errorf("phase %s launch planning got member %s with no state; refusing a producer bug", phase.Name, snapshot.Hostname)
		}
		switch verdict.State {
		case stateMovedOn, stateIgnored:
			// a superseded pass was recorded when it settled, and routing owns
			// a write-off; nothing launches, holds or parks here
		case stateComing:
			// work at this phase holds the cohort; work elsewhere keeps the member out of it
			switch verdict.Coming {
			case comingRunning, comingRouted, comingRetest:
				coming = true
			case comingRepairing:
				// a member under repair holds its group as an away one does
				coming = true
			case comingInFlight, comingUpstream:
			default:
				return nil, nil, refuseState(snapshot.Hostname, verdict, "launch planning")
			}
		case stateParked:
			switch verdict.Parked {
			case parkedCanceled:
				actions = append(actions, canceledParkRecord(phase, snapshot.NodeRef))
			case parkedUnrouted, parkedRetestFailed:
				heldForReview = true
			default:
				return nil, nil, refuseState(snapshot.Hostname, verdict, "launch planning")
			}
		case stateSettled:
			cohort = append(cohort, snapshot.NodeRef)
			accompanying = append(accompanying, snapshot.Hostname)
		case stateDue:
			cohort = append(cohort, snapshot.NodeRef)
			dueHostnames = append(dueHostnames, snapshot.Hostname)
			due++
			if decided == dispositionFirstLaunch {
				// first-launch evidence has no verdict to record
				continue
			}
			// a failure with attempts left is written as it happens, not only
			// at exhaustion; the store and the delta rule keep re-observation
			// to one row
			underCap, recordErr := underCapFailureRecord(phase, snapshot, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed)
			if recordErr != nil {
				return nil, nil, recordErr
			}
			actions = append(actions, underCap...)
			// this launch is the next attempt, hence +1
			launchReasons[snapshot.Hostname] = fmt.Sprintf("attempt %d of %d", snapshot.NumberOfRuns+1, phase.MaxTestRuns)
		default:
			return nil, nil, refuseState(snapshot.Hostname, verdict, "launch planning")
		}
	}
	// a park for review holds the cohort whole: relaunching the rest would retire
	// the phase around evidence nobody reviewed, and a settled pass defers
	if heldForReview {
		return actions, nil, nil
	}
	// a group with work coming here only waits. With nothing due there is
	// nothing to start — which is also what keeps an all-passed group from
	// being relaunched or borrowed: its work here is finished. A cohort
	// thinned below the readiness gate's bar waits for routing or review
	if coming || due == 0 || len(cohort) < quorum {
		return actions, nil, nil
	}

	// a settled pass in a launching cohort is there for company: its receipt
	// names who it launches for, summarized past three names because the
	// receipt is a log line, never a host dump
	slices.Sort(dueHostnames)
	forWhom := strings.Join(dueHostnames, ", ")
	if len(dueHostnames) > 3 {
		forWhom = fmt.Sprintf("%d retrying members", len(dueHostnames))
	}
	for _, hostname := range accompanying {
		launchReasons[hostname] = "accompanying the group's rerun for " + forWhom
	}

	floor, err := launchFloor(phase.LaunchMode, len(cohort))
	if err != nil {
		return nil, nil, err
	}
	if !testNeedsRun(read.Test, read.Statuses, cohort, phase.MaxTestRuns) {
		return actions, nil, nil
	}
	stagger := int(phase.Stagger / time.Second)
	launch := newLaunchAction(phase.Name, phase.LaunchUnit, cohort,
		read.Test.ScriptName, read.Test.WorkflowName, group, floor, stagger, launchReasons, read.Test.Tags, read.Test.Invocations)
	launch.FrameworkConfig = slices.Clone(read.Test.FrameworkConfig)
	launch.FrameworkName = read.Test.FrameworkName
	return actions, []PlannedAction{launch}, nil
}

// groupOwesResolution reports whether any member's state leaves the group's
// campaign open. Pass graduation gates on it so the group advances together:
// a domain reset then reruns the cohort intact, which a graduated-out pass
// could not rejoin
func groupOwesResolution(snapshots []nodePhaseSnapshot, verdicts map[string]memberVerdict) (bool, error) {
	for _, snapshot := range snapshots {
		verdict, judged := verdicts[snapshot.Hostname]
		if !judged {
			return false, fmt.Errorf("member %s reached the group's campaign with no state; refusing a producer bug", snapshot.Hostname)
		}
		open, err := verdict.keepsCampaignOpen(snapshot.Hostname)
		if err != nil || open {
			return open, err
		}
	}
	return false, nil
}

// retestCandidate is one group member as the retest planner sees it
type retestCandidate struct {
	ref     NodeRef
	verdict memberVerdict
}

// planRetestReset plans one unit-wide reset so it lands whole or not at all; an
// ignored, moved-on or parked member stays out, since the reset would clear the
// evidence its state rests on, and the unit acts together, so it waits while the
// gate says the group is waiting on a member
func planRetestReset(phase phaseSpec, members []retestCandidate, waiting int) ([]PlannedAction, error) {
	if waiting > 0 {
		return nil, nil
	}
	var unit []NodeRef
	returned := false
	for _, member := range members {
		switch member.verdict.State {
		case stateIgnored, stateMovedOn, stateParked:
			continue
		case stateDue, stateSettled, stateComing, stateHeldByOthers, stateStranded:
		default:
			return nil, refuseState(member.ref.Hostname, member.verdict, "the retest reset")
		}
		unit = append(unit, member.ref)
		returned = returned || member.verdict.retestsHere(phase)
	}
	if !returned {
		return nil, nil
	}
	return []PlannedAction{newResetPhaseTestAction(phase.Name, phase.GroupingUnit, unit, phase.Suite)}, nil
}

// keepsCampaignOpen reports a member whose work at the phase it owes is
// unfinished: due, parked for an operator, held, or coming back to it
func (v memberVerdict) keepsCampaignOpen(hostname string) (bool, error) {
	switch v.State {
	case stateDue, stateParked, stateHeldByOthers, stateStranded, stateComing:
		return true, nil
	case stateSettled, stateMovedOn, stateIgnored:
		return false, nil
	}
	return false, refuseState(hostname, v, "the group's campaign")
}

// planLaunchSets joins ready groups with due work into sets of combine for a
// combining phase, rotating partners deterministically each round so a failing
// group is not condemned to retry the same partners forever; the leftover that
// cannot fill a set rotates through every group too, and fewer candidates than
// one set wait instead of launching short
func planLaunchSets(candidates []string, combine int, round int64) (sets [][]string, waiting []string, err error) {
	if round < 0 {
		return nil, nil, fmt.Errorf("combining got round %d; refusing a producer bug", round)
	}
	if combine < 2 {
		return nil, nil, fmt.Errorf("combining got combine %d; refusing a producer bug", combine)
	}
	seen := make(map[string]bool, len(candidates))
	seats := make([]string, 0, len(candidates))
	for _, group := range candidates {
		if group == "" {
			return nil, nil, fmt.Errorf("combining got an empty group label; refusing a producer bug")
		}
		if seen[group] {
			return nil, nil, fmt.Errorf("combining got group %q twice; refusing a producer bug", group)
		}
		seen[group] = true
		seats = append(seats, group)
	}
	slices.Sort(seats)
	if len(seats) < combine {
		return nil, seats, nil
	}
	leftover := len(seats) % combine
	// with nothing left over the first seat stays fixed and the rest rotate;
	// with a leftover every seat rotates, so no group is exempt from waiting
	var fixed []string
	if leftover == 0 {
		fixed, seats = seats[:1], seats[1:]
	}
	if shift := int(round % int64(len(seats))); shift > 0 {
		seats = append(slices.Clone(seats[len(seats)-shift:]), seats[:len(seats)-shift]...)
	}
	ring := slices.Concat(fixed, seats)
	full := len(ring) - leftover
	waiting = ring[full:]
	// the ring folds into combine rows, every other one reversed, and each
	// column is a set: for two rows that is the first seat with the last
	columns := full / combine
	for column := 0; column < columns; column++ {
		set := make([]string, combine)
		for row := range set {
			offset := column
			if row%2 == 1 {
				offset = columns - 1 - column
			}
			set[row] = ring[row*columns+offset]
		}
		sets = append(sets, set)
	}
	return sets, waiting, nil
}

// unitMember is one member of a launch unit as the partner check sees it:
// label is the unit it would join at this phase, verdict its state at the
// phase that judged it, and hostname names it in a refusal
type unitMember struct {
	hostname string
	label    string
	verdict  memberVerdict
}

// partnerExpected reports whether a launch unit outside the waiting ones is
// expected to reach the pairing table without a new operator action, so a
// wait that will end by itself stays silent. Pure and total: a state this
// switch does not handle is refused, not guessed
func partnerExpected(waiting []string, members []unitMember) (bool, error) {
	waits := make(map[string]bool, len(waiting))
	for _, label := range waiting {
		waits[label] = true
	}
	expected := false
	for _, member := range members {
		counts := false
		switch member.verdict.State {
		case stateComing:
			// whatever brings it back, it arrives without anyone acting
			counts = true
		case stateDue:
			// with no set formed every ready due group waits, so a due member of
			// another unit is withheld by its own gate, which ends by itself or
			// already notifies; asking for a different partner would mislead
			counts = true
		case stateHeldByOthers:
			// someone else's hold is transient, and a notice would post and clear around it
			counts = true
		case stateParked:
			// a parked unit already carries its own review notice, and fixing it
			// is the operator's right action; a second notice asking for a
			// different partner would mislead
			counts = true
		case stateStranded, stateSettled, stateMovedOn, stateIgnored:
		default:
			return false, refuseState(member.hostname, member.verdict, "the launch partner check")
		}
		// a blank label is never a waiting one, so missing data counts as expected
		if counts && !waits[member.label] {
			expected = true
		}
	}
	return expected, nil
}

// noLaunchPartnerReason names the partnerless wait from facts that hold
// still across ticks and across the unit's groups, since the notice's dedup
// hashes its reason
func noLaunchPartnerReason(phase phaseSpec, waiting []string) string {
	labels := slices.Sorted(slices.Values(waiting))
	return fmt.Sprintf("%s launches %d %ss at a time; %d ready (%s), %d more needed and none is on its way",
		phase.Name, phase.LaunchCombine, phase.LaunchUnit, len(labels), strings.Join(labels, ", "), phase.LaunchCombine-len(labels))
}

// testNeedsRun says whether any cohort member still owes this test a run. An
// advisory test owes exactly one — any recorded outcome settles it — and a
// required test owes runs until a non-blocking outcome or the cap. The
// blocking judgment derives from the fold's declaration lists so the two can
// never disagree
func testNeedsRun(test suite, statuses map[string]nodeTestStatus, cohort []NodeRef, maxTestRuns int) bool {
	for _, node := range cohort {
		status, recorded := statuses[node.DatacenterNodeID]
		if !recorded {
			return true
		}
		if test.AdvisoryOnFailure {
			continue
		}
		if slices.Contains(nonBlockingEvents, status.LatestEvent) {
			continue
		}
		if status.NumberOfRuns < maxTestRuns {
			return true
		}
	}
	return false
}

// planLaunchReceipts turns every dispatch's fate into the projection's
// receipts. Receipts are dispatch bookkeeping, never test evidence: a
// refusal means the gate answered no — not run by decision, the projection's
// SKIPPED — a failure means the attempt broke before any answer, ERRORED,
// a launch marks its launched subset in progress, and an unconfirmed start
// records the call's failure for every requested node. Every shape
// re-evaluates next tick, so next step stays the phase; a report that is none
// of these is a producer bug, because receipting it as any would lie
func planLaunchReceipts(launches []launchReport) ([]PlannedAction, error) {
	receipts := make([]PlannedAction, 0, len(launches))
	for _, launch := range launches {
		switch {
		case launch.Failure != nil:
			record := newRecordAction(launch.Action.Phase, launch.Action.Nodes,
				pipeline.NodeTransitionPhaseErrored, pipeline.PhaseStatusErrored, pipeline.ReasonCodeNone,
				"launch failed: "+launch.Failure.Error())
			record.NextPhase = launch.Action.Phase
			receipts = append(receipts, record)
		case launch.Outcome.IsRefused:
			// the receipt lands only on the refused nodes: a peer whose pass
			// still stands keeps its pass — nothing about it changed
			blocked := make(map[string]bool, len(launch.Outcome.Blocked))
			for _, hostname := range launch.Outcome.Blocked {
				blocked[hostname] = true
			}
			nodes := make([]NodeRef, 0, len(launch.Outcome.Blocked))
			for _, node := range launch.Action.Nodes {
				if blocked[node.Hostname] {
					nodes = append(nodes, node)
				}
			}
			if len(nodes) == 0 {
				return nil, fmt.Errorf("refused launch of %s named no blocked nodes from its own action; refusing a producer bug", launch.Action.Phase)
			}
			record := newRecordAction(launch.Action.Phase, nodes,
				pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseStatusSkipped, pipeline.ReasonCodeNone,
				"launch refused: "+launch.Outcome.Reason)
			record.NextPhase = launch.Action.Phase
			receipts = append(receipts, record)
		case launch.Outcome.Unknown:
			// the call failed after its start may have gone out, so the
			// receipt records the failure and the possible start; the next
			// tick's evidence read shows whether the test runs
			record := newRecordAction(launch.Action.Phase, launch.Action.Nodes,
				pipeline.NodeTransitionPhaseErrored, pipeline.PhaseStatusErrored, pipeline.ReasonCodeNone,
				"launch call failed, outcome unknown; the test may have started: "+launch.Outcome.Reason)
			record.NextPhase = launch.Action.Phase
			receipts = append(receipts, record)
		case len(launch.Outcome.Launched) > 0:
			launched := make(map[string]bool, len(launch.Outcome.Launched))
			for _, hostname := range launch.Outcome.Launched {
				launched[hostname] = true
			}
			// one receipt per stated launch reason: the annotation is
			// per-member (a retry's budget position, an accompanying pass),
			// and one record can only tell one story
			nodesByReason := map[string][]NodeRef{}
			total := 0
			for _, node := range launch.Action.Nodes {
				if launched[node.Hostname] {
					reason := launch.Action.LaunchReasons[node.Hostname]
					nodesByReason[reason] = append(nodesByReason[reason], node)
					total++
				}
			}
			if total == 0 {
				return nil, fmt.Errorf("launch of %s reported hostnames outside its own action; refusing a producer bug", launch.Action.Phase)
			}
			for _, reason := range slices.Sorted(maps.Keys(nodesByReason)) {
				text := "started " + string(launch.Action.Phase)
				if reason != "" {
					text += "; " + reason
				}
				record := newRecordAction(launch.Action.Phase, nodesByReason[reason],
					pipeline.NodeTransitionPhaseStarted, pipeline.PhaseStatusInProgress, pipeline.ReasonCodeNone,
					text)
				record.NextPhase = launch.Action.Phase
				receipts = append(receipts, record)
			}
		default:
			return nil, fmt.Errorf("launch of %s reported neither a failure, a refusal, nor a launched node; refusing a producer bug", launch.Action.Phase)
		}
	}
	return receipts, nil
}
