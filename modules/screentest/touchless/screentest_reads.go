// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The read wrappers over the screentest module: test statuses, projection
// stories, and node locks. Status strings map into the package's event
// vocabulary here at the seam, so nothing above it can consume a status the
// vocabulary does not know
package touchless

import (
	"fmt"
	"slices"

	"go.temporal.io/sdk/workflow"

	nodehistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// readChunkSize bounds one read call's payload: the node list rides in the
// request and a row per node rides back
const readChunkSize = 512

// historyModule is the slice of modules/history the wrapper reads — the
// touchless capability reaching a module outside screentest/*, the same
// way registry.go and metrics.go do
type historyModule interface {
	LastEventsByTypeForWorkflow(ctx workflow.Context, hostnames []string, eventTypes []string) (map[string]map[string]*nodehistory.NodeHistory, error)
}

// pipelineEvidence implements EvidenceCapability over the screentest module
// and modules/history. It holds no pipeline identity: scope rides each call
// from the engine, so one instance serves any registered pipeline it is
// handed, reading by that scope's run-selection tag
type pipelineEvidence struct {
	screentest screentestModule
	history    historyModule
	// locate is the platform's naming rule, the one discovery labels by, so
	// a member known only from its runs is placed the same way
	locate func(hostname string) (NodeRef, error)
}

var _ EvidenceCapability = (*pipelineEvidence)(nil)

func newPipelineEvidence(module screentestModule, historyMod historyModule, locate func(hostname string) (NodeRef, error)) *pipelineEvidence {
	return &pipelineEvidence{screentest: module, history: historyMod, locate: locate}
}

//workflowcheck:ignore the map range only copies into a keyed map; no order is observable
func (e *pipelineEvidence) ReadTestStatuses(ctx workflow.Context, scope pipeline.ResolvedScope, phase pipeline.PhaseType, test suite, nodes []NodeRef) (map[string]nodeTestStatus, error) {
	if len(nodes) == 0 {
		return nil, nil
	}
	datacenterNodeIDs := make([]string, 0, len(nodes))
	hostnameByID := make(map[string]string, len(nodes))
	for _, node := range nodes {
		// one call collapsed a repeated id; two chunks would each answer it
		if _, seen := hostnameByID[node.DatacenterNodeID]; !seen {
			datacenterNodeIDs = append(datacenterNodeIDs, node.DatacenterNodeID)
		}
		hostnameByID[node.DatacenterNodeID] = node.Hostname
	}
	statuses := make(map[string]nodeTestStatus, len(datacenterNodeIDs))
	for chunk := range slices.Chunk(datacenterNodeIDs, readChunkSize) {
		// both pins are this pipeline's read contract: an age bound would let
		// verdicts silently expire (evidence settles by attempt caps, never by
		// age), and reading across the pipeline's own resets would resurrect
		// forgotten history
		result, err := e.screentest.GetPipelineTestStatuses(ctx, pipeline.GetPipelineTestStatusesArgs{
			ScriptName:        test.ScriptName,
			WorkflowName:      test.WorkflowName,
			DatacenterNodeIDs: chunk,
			// A dispatch suite is selected by its recorded phase name, not a tag:
			// tags match any-of, so a suite tag would widen the read instead of narrowing it.
			Tags:        []string{scope.RunSelectionTag()},
			PhaseName:   recordedPhaseName(phase, test),
			Scope:       scope.Scope(),
			Lookback:    0,
			ApplyResets: true,
		})
		if err != nil {
			return nil, fmt.Errorf("read statuses for test %s: %w", test.name(phase), err)
		}
		if result == nil {
			return nil, fmt.Errorf("status read for test %s returned no result; refusing a producer bug", test.name(phase))
		}
		for _, status := range result.Statuses {
			if status.DatacenterNodeID == "" {
				return nil, fmt.Errorf("test %s status carries no datacenter node id; refusing a producer bug", test.name(phase))
			}
			event, runs, err := mapTestEvent(status.EventType, status.NumberOfRuns)
			if err != nil {
				return nil, fmt.Errorf("test %s status for node %s: %w", test.name(phase), hostnameByID[status.DatacenterNodeID], err)
			}
			if _, dup := statuses[status.DatacenterNodeID]; dup {
				return nil, fmt.Errorf("test %s status names node %s twice; refusing a producer bug", test.name(phase), hostnameByID[status.DatacenterNodeID])
			}
			runsByEvent := make(map[history.EventType]int, len(status.NumberOfRunsByEventType))
			for eventType, count := range status.NumberOfRunsByEventType {
				runsByEvent[history.EventType(eventType)] = count
			}
			statuses[status.DatacenterNodeID] = nodeTestStatus{
				LatestEvent:  event,
				LastEventAt:  status.OccurredAt,
				NumberOfRuns: runs,
				RunsByEvent:  runsByEvent,
			}
		}
	}
	return statuses, nil
}

func (e *pipelineEvidence) RecordedStories(ctx workflow.Context, scope pipeline.ResolvedScope, datacenterNodeIDs []string) (map[string]RecordedStory, error) {
	stories := make(map[string]RecordedStory, len(datacenterNodeIDs))
	for chunk := range slices.Chunk(datacenterNodeIDs, readChunkSize) {
		result, err := e.screentest.GetNodeLastTransitions(ctx, pipeline.GetNodeLastTransitionsArgs{
			Scope:             scope.Scope(),
			DatacenterNodeIDs: chunk,
			// a story a reset disowned must not re-enter decisions
			ApplyResets: true,
			// the delta rule needs the pass-verdict set
			IncludePassedPhases: true,
		})
		if err != nil {
			return nil, fmt.Errorf("read recorded stories for %d nodes: %w", len(chunk), err)
		}
		if result == nil {
			return nil, fmt.Errorf("recorded-story read returned no result; refusing a producer bug")
		}
		for _, transition := range result.Transitions {
			if transition.DatacenterNodeID == "" {
				return nil, fmt.Errorf("recorded-story read returned a transition with no datacenter node id; refusing a producer bug")
			}
			if _, seen := stories[transition.DatacenterNodeID]; seen {
				return nil, fmt.Errorf("recorded-story read returned node %s twice; one node has one current story", transition.DatacenterNodeID)
			}
			story := RecordedStory{
				Transition: transition.TransitionType,
				Phase:      transition.CurrentPhase,
				Status:     transition.CurrentPhaseStatus,
				ReasonCode: transition.ReasonCode,
			}
			if transition.Reason != nil {
				story.Reason = *transition.Reason
			}
			passed := make(map[pipeline.PhaseType]bool, len(transition.PassedPhases))
			for _, phase := range transition.PassedPhases {
				passed[phase] = true
			}
			story.PassedPhases = passed
			stories[transition.DatacenterNodeID] = story
		}
	}
	return stories, nil
}

func (e *pipelineEvidence) RoutedNodes(ctx workflow.Context, scope pipeline.ResolvedScope, datacenterNodeIDs []string) (map[string]bool, error) {
	routed := map[string]bool{}
	for chunk := range slices.Chunk(datacenterNodeIDs, readChunkSize) {
		result, err := e.screentest.GetNodeLastTransitions(ctx, pipeline.LatestHandoffArgs(scope.Scope(), chunk))
		if err != nil {
			return nil, fmt.Errorf("read routed nodes among %d nodes: %w", len(chunk), err)
		}
		if result == nil {
			return nil, fmt.Errorf("routed-node read returned no result; refusing a producer bug")
		}
		for _, transition := range result.Transitions {
			if transition.TransitionType == pipeline.NodeTransitionRoutedToBreakfix {
				routed[transition.DatacenterNodeID] = true
			}
		}
	}
	return routed, nil
}

func (e *pipelineEvidence) RunParticipants(ctx workflow.Context, scope pipeline.ResolvedScope, phase pipeline.PhaseType, test suite) ([]runParticipant, error) {
	// the pipeline's tag scopes the read to runs this pipeline started, like
	// every other evidence read
	rows, err := e.screentest.GetTestRunParticipants(ctx, pipeline.GetPipelineRunParticipantsArgs{
		ScriptName:   test.ScriptName,
		WorkflowName: test.WorkflowName,
		Tags:         []string{scope.RunSelectionTag()},
		PhaseName:    recordedPhaseName(phase, test),
		Scope:        scope.Scope(),
	})
	if err != nil {
		return nil, fmt.Errorf("read run participants for test %s: %w", test.name(phase), err)
	}
	participants := make([]runParticipant, 0, len(rows))
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		if row.Hostname == "" {
			return nil, fmt.Errorf("run-participant read returned a row with no hostname; refusing a producer bug")
		}
		if seen[row.Hostname] {
			return nil, fmt.Errorf("run-participant read returned hostname %s twice; one hostname has one latest participation", row.Hostname)
		}
		seen[row.Hostname] = true
		if row.DatacenterNodeID == "" {
			// participation without durable identity cannot be judged by the
			// evidence walk; skipped the way discovery skips unregistered
			// nodes — nomination is lossy by license and self-heals
			continue
		}
		ref, err := e.locate(row.Hostname)
		if err != nil {
			return nil, err
		}
		ref.DatacenterNodeID = row.DatacenterNodeID
		participants = append(participants, runParticipant{NodeRef: ref, LastActiveAt: row.LastEventAt})
	}
	return participants, nil
}

// RemediationEvents reads the newest breakfix-entry and breakfix-exit
// attestation per hostname: the one history read the planner's on_return
// fold takes per tick
//
//workflowcheck:ignore the map range only copies into a keyed map; no order is observable
func (e *pipelineEvidence) RemediationEvents(ctx workflow.Context, hostnames []string) (map[string]remediationEvents, error) {
	if len(hostnames) == 0 {
		return nil, nil
	}
	events := make(map[string]remediationEvents, len(hostnames))
	for chunk := range slices.Chunk(hostnames, readChunkSize) {
		rows, err := e.history.LastEventsByTypeForWorkflow(ctx, chunk, []string{nodehistory.ENTERED_BREAKFIX, nodehistory.EXITED_BREAKFIX})
		if err != nil {
			return nil, fmt.Errorf("read remediation events for %d hostnames: %w", len(chunk), err)
		}
		for hostname, byType := range rows {
			var entry remediationEvents
			if row := byType[nodehistory.ENTERED_BREAKFIX]; row != nil {
				entry.EnteredAt = row.OccurredAt
			}
			if row := byType[nodehistory.EXITED_BREAKFIX]; row != nil {
				entry.ExitedAt = row.OccurredAt
			}
			events[hostname] = entry
		}
	}
	return events, nil
}

func (e *pipelineEvidence) RetestMarks(ctx workflow.Context, scope pipeline.ResolvedScope, phase pipeline.PhaseType, datacenterNodeIDs []string) (map[string]retestMarks, error) {
	result, err := e.screentest.GetPipelineRetestMarks(ctx, pipeline.GetPipelineRetestMarksArgs{
		Scope: scope.Scope(), Phase: phase, DatacenterNodeIDs: datacenterNodeIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("read pipeline retest marks for phase %s: %w", phase, err)
	}
	if result == nil {
		return nil, fmt.Errorf("pipeline retest marks read returned no result; refusing a producer bug")
	}
	marks := make(map[string]retestMarks, len(result.Marks))
	for _, mark := range result.Marks {
		if mark.DatacenterNodeID == "" {
			return nil, fmt.Errorf("pipeline retest marks read returned a row with no datacenter node id; refusing a producer bug")
		}
		nodeMarks := retestMarks{ResetAt: mark.ResetAt}
		if mark.RoutedAt != nil {
			nodeMarks.RoutedAt = *mark.RoutedAt
		}
		marks[mark.DatacenterNodeID] = nodeMarks
	}
	return marks, nil
}

// screentestLocks implements NodeLockCapability over the screentest module,
// which honors the capability's bounded-custody contract itself: runs
// release their own locks, and a background schedule reaps locks whose
// runs went inactive
type screentestLocks struct {
	screentest screentestModule
}

var _ NodeLockCapability = (*screentestLocks)(nil)

func newScreentestLocks(module screentestModule) *screentestLocks {
	return &screentestLocks{screentest: module}
}

func (l *screentestLocks) ReadLockHolders(ctx workflow.Context, hostnames []string) (map[string]lockHolder, error) {
	if len(hostnames) == 0 {
		return nil, nil
	}
	locked := map[string]lockHolder{}
	for chunk := range slices.Chunk(hostnames, readChunkSize) {
		locks, err := l.screentest.GetLockedNodes(ctx, chunk)
		if err != nil {
			return nil, fmt.Errorf("read node locks for %d nodes: %w", len(chunk), err)
		}
		for _, lock := range locks {
			if lock.Hostname == "" {
				return nil, fmt.Errorf("node lock with no hostname; refusing a producer bug")
			}
			locked[lock.Hostname] = lockHolder{WorkflowID: lock.WorkflowID, RunID: lock.RunID}
		}
	}
	return locked, nil
}
