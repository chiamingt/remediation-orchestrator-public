// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The recorder wrapper: makes record actions durable through the pipeline
// store's batch write. One record action is one transition/state header over
// its node set
package touchless

import (
	"encoding/json"
	"fmt"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// recordChunkSize bounds one write call's nodes across its records
const recordChunkSize = 1000

// recordChunkBytes bounds one write call's encoded records, because each part
// repeats its header and a reason is free text
const recordChunkBytes = 256 << 10

// pipelineRecorder implements RecorderCapability over the pipeline store
type pipelineRecorder struct {
	screentest screentestModule
	bindings   pipelineBindings
}

var _ RecorderCapability = (*pipelineRecorder)(nil)

func newPipelineRecorder(module screentestModule, bindings pipelineBindings) *pipelineRecorder {
	return &pipelineRecorder{screentest: module, bindings: bindings}
}

// recordPart is one record's header over some of its nodes
type recordPart struct {
	// at maps a chunk's failures back to the record they fail, since one
	// record can span chunks and one chunk carries many records
	at             int
	args           pipeline.BatchApplyNodeTransitionArgs
	transitionType pipeline.NodeTransitionType
	phase          pipeline.PhaseType
}

// RecordTransitions writes the record actions in list order, packed into few calls so a tick
// that graduates many small groups does not pay a call per record. A skipped or failed node
// errors the call: a silently missing record is a lie the projection tells forever.
//
// An unbound role is a producer bug, so it fails the call before any write. The records on
// unrelated nodes still write, and a record is held back only when an earlier record on one of
// its nodes failed: a later record can depend on an earlier one (a pass before its move), and
// the held-back rest re-emits next tick
func (r *pipelineRecorder) RecordTransitions(ctx workflow.Context, pipelineRunID int64, records []PlannedAction) error {
	for _, record := range records {
		if _, err := r.recordHeader(pipelineRunID, record); err != nil {
			return err
		}
	}
	return firstError(r.recordBatched(ctx, pipelineRunID, records))
}

// RecordTransitionsEach is RecordTransitions for records that belong to
// independent callers: it answers one error per record and keeps writing the
// records no earlier failed record shares a node with, so one group's failure
// leaves the other groups' records written
func (r *pipelineRecorder) RecordTransitionsEach(ctx workflow.Context, pipelineRunID int64, records []PlannedAction) []error {
	return r.recordBatched(ctx, pipelineRunID, records)
}

func firstError(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// recordBatched answers one error per record
func (r *pipelineRecorder) recordBatched(ctx workflow.Context, pipelineRunID int64, records []PlannedAction) []error {
	chunks, buildErrs := r.buildChunks(pipelineRunID, records)
	return r.sendChunks(ctx, records, chunks, buildErrs)
}

// buildChunks packs the records' parts into write calls and answers each
// record's build error. A record that fails partway keeps its earlier parts in
// the chunks, so the call layout does not depend on which record failed; the
// send stage drops them
func (r *pipelineRecorder) buildChunks(pipelineRunID int64, records []PlannedAction) ([][]recordPart, []error) {
	buildErrs := make([]error, len(records))
	var chunks [][]recordPart
	var chunk []recordPart
	chunkNodes, chunkBytes := 0, 0
	closeChunk := func() {
		chunks = append(chunks, chunk)
		chunk, chunkNodes, chunkBytes = nil, 0, 0
	}
build:
	for i, record := range records {
		header, err := r.recordHeader(pipelineRunID, record)
		if err != nil {
			buildErrs[i] = err
			continue
		}
		remaining := record.Nodes
		for len(remaining) > 0 {
			part, take, size, err := fitRecordPart(header, remaining, min(len(remaining), recordChunkSize-chunkNodes), recordChunkBytes-chunkBytes)
			if err == nil && take == 0 && len(chunk) == 0 {
				err = fmt.Errorf("record %s at phase %s does not fit one write call with a single node (%d-byte budget); refusing to send an oversized payload",
					record.TransitionType, record.Phase, recordChunkBytes)
			}
			if err != nil {
				buildErrs[i] = err
				continue build
			}
			if take == 0 {
				closeChunk()
				continue
			}
			part.at = i
			chunk = append(chunk, part)
			chunkNodes += take
			chunkBytes += size
			remaining = remaining[take:]
			if chunkNodes == recordChunkSize || chunkBytes >= recordChunkBytes {
				closeChunk()
			}
		}
	}
	if len(chunk) > 0 {
		chunks = append(chunks, chunk)
	}
	return chunks, buildErrs
}

// sendChunks writes the chunks in order and answers one error per record,
// starting from the build errors. A record is withheld when an earlier record
// on one of its nodes failed, since it can depend on that record; a later
// record's failure never holds back an earlier one, which has nothing to wait
// for. A chunk's call error fails exactly the records with parts in it
func (r *pipelineRecorder) sendChunks(ctx workflow.Context, records []PlannedAction, chunks [][]recordPart, buildErrs []error) []error {
	errs := slices.Clone(buildErrs)
	// firstFailed is the lowest index of a failed record on each node
	firstFailed := map[string]int{}
	markNodes := func(i int) {
		for _, node := range records[i].Nodes {
			if at, ok := firstFailed[node.Hostname]; !ok || i < at {
				firstFailed[node.Hostname] = i
			}
		}
	}
	for i, err := range errs {
		if err != nil {
			markNodes(i)
		}
	}
	fail := func(i int, err error) {
		if errs[i] != nil {
			return
		}
		errs[i] = err
		markNodes(i)
	}
	// withheld is the error of a record an earlier failed record shares a node with
	withheld := func(part recordPart) error {
		for _, node := range records[part.at].Nodes {
			if at, ok := firstFailed[node.Hostname]; ok && at < part.at {
				origin := records[at]
				return fmt.Errorf("record %s at phase %s not sent: earlier record %s at phase %s on node %s failed: %w",
					part.transitionType, part.phase, origin.TransitionType, origin.Phase, node.Hostname, errs[at])
			}
		}
		return nil
	}

	for _, all := range chunks {
		var parts []recordPart
		for _, part := range all {
			if errs[part.at] == nil {
				if err := withheld(part); err != nil {
					fail(part.at, err)
				}
			}
			if errs[part.at] == nil {
				parts = append(parts, part)
			}
		}
		if len(parts) == 0 {
			continue
		}
		args := pipeline.ApplyTransitionRecordsArgs{Records: make([]pipeline.BatchApplyNodeTransitionArgs, 0, len(parts))}
		for _, part := range parts {
			args.Records = append(args.Records, part.args)
		}
		result, err := r.screentest.ApplyTransitionRecords(ctx, args)
		if err != nil {
			// the error is not attributable below the call, so the message names where it starts
			nodeCount := 0
			for _, part := range parts {
				nodeCount += len(part.args.Nodes)
			}
			first := parts[0]
			err = fmt.Errorf("record %s at phase %s and %d following records for %d nodes in all: %w",
				first.transitionType, first.phase, len(parts)-1, nodeCount, err)
			// an activity timeout or a lost worker can surface after some of the
			// call's rows committed, so no record in it can be called written;
			// each fails and re-emits next tick
			for _, part := range parts {
				fail(part.at, err)
			}
			continue
		}
		if result == nil || len(result.Records) != len(parts) {
			err = fmt.Errorf("recording %d records returned a mismatched result; refusing a producer bug", len(parts))
			for _, part := range parts {
				fail(part.at, err)
			}
			continue
		}
		for i, part := range parts {
			landed := result.Records[i]
			if len(landed.SkippedHostnames) > 0 || len(landed.FailedNodes) > 0 {
				fail(part.at, fmt.Errorf("record %s for %d nodes at phase %s did not land for every node (skipped %v, failed %v)",
					part.transitionType, len(part.args.Nodes), part.phase, landed.SkippedHostnames, landed.FailedNodes))
			}
		}
	}
	return errs
}

// fitRecordPart is the header over the most of nodes, up to limit, whose
// encoded part fits budget; a take of 0 means not even one node fits. The full
// limit is tried first because it fits in the common case
func fitRecordPart(header recordPart, nodes []NodeRef, limit, budget int) (recordPart, int, int, error) {
	sized := func(take int) (recordPart, int, error) {
		part := header
		part.args.Nodes = batchNodes(nodes[:take])
		size, err := encodedSize(part.args)
		return part, size, err
	}
	part, size, err := sized(limit)
	if err != nil || size <= budget {
		return part, limit, size, err
	}
	fits, low, high := 0, 1, limit-1
	for low <= high {
		mid := (low + high) / 2
		candidate, candidateSize, err := sized(mid)
		if err != nil {
			return recordPart{}, 0, 0, err
		}
		if candidateSize <= budget {
			part, size, fits, low = candidate, candidateSize, mid, mid+1
		} else {
			high = mid - 1
		}
	}
	if fits == 0 {
		return recordPart{}, 0, 0, nil
	}
	return part, fits, size, nil
}

func encodedSize(args pipeline.BatchApplyNodeTransitionArgs) (int, error) {
	encoded, err := json.Marshal(args)
	if err != nil {
		return 0, fmt.Errorf("measure record payload: %w", err)
	}
	return len(encoded), nil
}

func batchNodes(nodes []NodeRef) []pipeline.BatchNodeTransitionNode {
	out := make([]pipeline.BatchNodeTransitionNode, 0, len(nodes))
	for _, node := range nodes {
		batchNode := pipeline.BatchNodeTransitionNode{Hostname: node.Hostname}
		if node.Domain != "" {
			domain := node.Domain
			batchNode.DomainName = &domain
		}
		if node.Rack != "" {
			rack := node.Rack
			batchNode.RackName = &rack
		}
		out = append(out, batchNode)
	}
	return out
}

// recordHeader builds the transition and state a record asserts over every
// one of its nodes
func (r *pipelineRecorder) recordHeader(pipelineRunID int64, record PlannedAction) (recordPart, error) {
	nextStep := record.NextPhase
	if nextStep == "" {
		nextStep = pipeline.PhaseNone
	}
	var toReservation *string
	if record.ToRole != "" {
		reservation, release, err := r.bindings.delivery(record.ToRole)
		if err != nil {
			return recordPart{}, fmt.Errorf("record %s at phase %s names an unbound role; refusing a producer bug: %w", record.TransitionType, record.Phase, err)
		}
		// delivery to a release role adds no reservation, so its records name none
		if !release {
			toReservation = &reservation
		}
	}
	part := recordPart{
		transitionType: record.TransitionType,
		phase:          record.Phase,
		args: pipeline.BatchApplyNodeTransitionArgs{
			Transition: pipeline.NodeTransitionArgs{
				PipelineRunID:  pipelineRunID,
				TransitionType: record.TransitionType,
				Phase:          record.Phase,
				ReasonCode:     record.ReasonCode,
				ToReservation:  toReservation,
			},
			State: pipeline.NodeStateArgs{
				CurrentPhase:       record.Phase,
				CurrentPhaseStatus: record.PhaseStatus,
				NextStep:           nextStep,
			},
		},
	}
	if record.Reason != "" {
		reason := record.Reason
		part.args.Transition.Reason = &reason
	}
	return part, nil
}
