// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"bytes"
	"context"
	"embed"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

// tickReplayWorkflowName is the workflow type every recorded tick history names
const tickReplayWorkflowName = "touchless_tick_replay"

// tickReplayRecordEnvVar turns the recorder on; it skips when this is unset
const tickReplayRecordEnvVar = "TOUCHLESS_TICK_REPLAY_RECORD"

// retiredTickChangeIDs are the version gates the engine no longer asks for.
// A tick in flight when their removal deploys still carries their markers
var retiredTickChangeIDs = []string{
	"touchless_batched_transition_records",
	"touchless_change_driven_slurm_sync",
	"touchless_compact_reads",
	"touchless_repairing_holds",
	"touchless_phase_wide_records",
	"touchless_pipeline_registration",
	"touchless_batch_launch",
}

//go:embed testdata/*.json
var tickReplayHistories embed.FS

// tickReplayObservation is what one run of the tick did, read after replay
type tickReplayObservation struct {
	runErr        error
	phaseErrors   int
	recordWrites  int
	batchLaunches int
	moves         int
}

// replayBoundary stands in for the activity production schedules at each
// module boundary, so the recorded history interleaves the tick's version
// markers with real commands in the order the tick reaches them
func replayBoundary(ctx workflow.Context, name string) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	_ = workflow.ExecuteActivity(ctx, "touchless_replay/"+name).Get(ctx, nil)
}

var tickReplayBoundaries = []string{
	"register_pipeline", "get_or_create_pipeline_run", "get_test_run_participants",
	"get_pipeline_test_statuses", "get_node_last_transitions", "apply_transition_records",
	"launch_screen_tests", "send_pipeline_notifications",
	"list_node_ids", "get_all_nodes", "run_scontrol_updates",
}

type replayScreentest struct{ *fakeScreentest }

func (r replayScreentest) RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error {
	replayBoundary(ctx, "register_pipeline")
	return r.fakeScreentest.RegisterPipeline(ctx, args)
}

func (r replayScreentest) GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.PipelineScope) (int64, error) {
	replayBoundary(ctx, "get_or_create_pipeline_run")
	return r.fakeScreentest.GetOrCreatePipelineRun(ctx, scope)
}

func (r replayScreentest) GetTestRunParticipants(ctx workflow.Context, args pipeline.GetPipelineRunParticipantsArgs) ([]history.RunParticipant, error) {
	replayBoundary(ctx, "get_test_run_participants")
	return r.fakeScreentest.GetTestRunParticipants(ctx, args)
}

func (r replayScreentest) GetPipelineTestStatuses(ctx workflow.Context, args pipeline.GetPipelineTestStatusesArgs) (*pipeline.GetPipelineTestStatusesResult, error) {
	replayBoundary(ctx, "get_pipeline_test_statuses")
	return r.fakeScreentest.GetPipelineTestStatuses(ctx, args)
}

func (r replayScreentest) GetNodeLastTransitions(ctx workflow.Context, args pipeline.GetNodeLastTransitionsArgs) (*pipeline.GetNodeLastTransitionsResult, error) {
	replayBoundary(ctx, "get_node_last_transitions")
	return r.fakeScreentest.GetNodeLastTransitions(ctx, args)
}

func (r replayScreentest) ApplyTransitionRecords(ctx workflow.Context, args pipeline.ApplyTransitionRecordsArgs) (*pipeline.ApplyTransitionRecordsResult, error) {
	replayBoundary(ctx, "apply_transition_records")
	return r.fakeScreentest.ApplyTransitionRecords(ctx, args)
}

func (r replayScreentest) LaunchScreenTests(ctx workflow.Context, call pipeline.LaunchScreenTestsCall) []pipeline.LaunchScreenTestResult {
	replayBoundary(ctx, "launch_screen_tests")
	return r.fakeScreentest.LaunchScreenTests(ctx, call)
}

func (r replayScreentest) SendPipelineNotifications(ctx workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64, notifications []pipeline.PipelineNotification) error {
	replayBoundary(ctx, "send_pipeline_notifications")
	return r.fakeScreentest.SendPipelineNotifications(ctx, channel, scope, pipelineRunID, notifications)
}

type replayRegistry struct{ *noderegistry.MockNodeRegistry }

func (r replayRegistry) ListNodeIDs(ctx workflow.Context, args noderegistry.ListNodeIDsArgs) ([]noderegistry.HostnameNodeID, error) {
	replayBoundary(ctx, "list_node_ids")
	return r.MockNodeRegistry.ListNodeIDs(ctx, args)
}

type replaySlurm struct{ *fakeSlurm }

func (r replaySlurm) GetAllNodes(ctx workflow.Context, filters slurm.NodeFilters, freshness placementFreshness) ([]*slurm.Node, error) {
	replayBoundary(ctx, "get_all_nodes")
	return r.fakeSlurm.GetAllNodes(ctx, filters, freshness)
}

func (r replaySlurm) RunScontrolUpdates(ctx workflow.Context, nodeIDs []string, script string, timeout time.Duration) (*command.ExecuteCommandResult, error) {
	replayBoundary(ctx, "run_scontrol_updates")
	return r.fakeSlurm.RunScontrolUpdates(ctx, nodeIDs, script, timeout)
}

// tickReplaySpec is one phase whose first domain passed and graduates, so the
// tick writes records and moves, while its second domain launches for the
// first time
func tickReplaySpec() map[string]any {
	return map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"screening"}, []string{"healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suite": "snst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

// tickReplayWorkflow runs one live tick over a world rebuilt from scratch on
// every run, so a replay judges the same world the recording did
func tickReplayWorkflow(scope pipeline.ResolvedScope, seen *tickReplayObservation) func(workflow.Context) error {
	return func(ctx workflow.Context) error {
		hosts := []string{"n1", "n2", "n3", "n4"}
		slurmFake := &fakeSlurm{
			reservations: []string{"res-screening", "res-healthy"},
			nodesByResv:  map[string][]string{"res-screening": hosts},
			statesByHost: map[string][]string{},
			domainByHost: map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom2", "n4": "dom2"},
			membership:   map[string][]string{},
		}
		registry := &noderegistry.MockNodeRegistry{}
		for _, host := range hosts {
			slurmFake.statesByHost[host] = []string{slurmStateIdle}
			slurmFake.membership[host] = []string{"res-screening"}
			registry.Nodes = append(registry.Nodes, registryNode(host, "d-"+host))
		}
		passedAt := workflow.Now(ctx).Add(-time.Hour)
		screentestFake := &fakeScreentest{
			pipelineRunID:  1,
			eligibleFilter: "*",
			testStatuses: []pipeline.PipelineTestStatus{
				{DatacenterNodeID: "d-n1", EventType: "PASSED", NumberOfRuns: 1, OccurredAt: passedAt},
				{DatacenterNodeID: "d-n2", EventType: "PASSED", NumberOfRuns: 1, OccurredAt: passedAt},
			},
		}
		module, err := assembleSlurmWrappedPipeline(ModuleConfig{Platform: PlatformSlurm}, replaySlurm{slurmFake},
			replayScreentest{screentestFake}, replayRegistry{registry}, newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{},
			func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
		if err != nil {
			return err
		}
		result, runErr := runPipelineDict(module, ctx, tickReplaySpec(), scope, false)
		*seen = tickReplayObservation{
			runErr:        runErr,
			recordWrites:  screentestFake.writes,
			batchLaunches: len(screentestFake.batchCalls),
			moves:         len(slurmFake.runs),
		}
		if result != nil {
			seen.phaseErrors = len(result.PhaseErrors)
		}
		return nil
	}
}

func loadTickHistory(t *testing.T, name string) *historypb.History {
	t.Helper()
	data, err := tickReplayHistories.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	hist, err := temporalclient.HistoryFromJSON(bytes.NewReader(data), temporalclient.HistoryJSONOptions{})
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return hist
}

// versionMarkers lists the change IDs the history recorded version markers
// for, in event order
func versionMarkers(t *testing.T, hist *historypb.History) []string {
	t.Helper()
	var ids []string
	for _, event := range hist.GetEvents() {
		marker := event.GetMarkerRecordedEventAttributes()
		if marker == nil || marker.GetMarkerName() != "Version" {
			continue
		}
		var id string
		if err := converter.GetDefaultDataConverter().FromPayloads(marker.GetDetails()["change-id"], &id); err != nil {
			t.Fatalf("decode version marker %d: %v", event.GetEventId(), err)
		}
		ids = append(ids, id)
	}
	return ids
}

func replayTick(t *testing.T, hist *historypb.History) tickReplayObservation {
	t.Helper()
	started := hist.GetEvents()[0].GetWorkflowExecutionStartedEventAttributes()
	var seen tickReplayObservation
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(tickReplayWorkflow(liveScope(t), &seen), workflow.RegisterOptions{Name: tickReplayWorkflowName})
	if err := replayer.ReplayWorkflowHistoryWithOptions(temporallog.NewStructuredLogger(slogt.New(t)), hist,
		worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: started.GetWorkflowId(), RunID: started.GetOriginalExecutionRunId()}}); err != nil {
		t.Fatalf("replay tick: %v", err)
	}
	if seen.runErr != nil || seen.phaseErrors > 0 {
		t.Fatalf("replayed tick failed: %v, %d phase errors", seen.runErr, seen.phaseErrors)
	}
	if seen.recordWrites == 0 || seen.moves == 0 {
		t.Fatalf("replayed tick = %+v, want records written and a move run", seen)
	}
	return seen
}

// a tick recorded while the retired gates still asked for their versions
// carries their markers between its commands; it must replay on code that no
// longer asks, or a tick in flight across the deploy would block
func TestTickRecordedWithRetiredGatesReplays(t *testing.T) {
	t.Parallel()
	hist := loadTickHistory(t, "tick_history_retired_gates.json")
	markers := versionMarkers(t, hist)
	for _, id := range retiredTickChangeIDs {
		if !slices.Contains(markers, id) {
			t.Fatalf("fixture markers = %v, want %s recorded", markers, id)
		}
	}
	if seen := replayTick(t, hist); seen.batchLaunches != 1 {
		t.Errorf("replayed launches = %+v, want the one batch call the history recorded", seen)
	}
}

// a tick recorded by the current code pins the command sequence itself, so a
// change to it that skips a version gate fails here
func TestTickRecordedWithoutRetiredGatesReplays(t *testing.T) {
	t.Parallel()
	hist := loadTickHistory(t, "tick_history.json")
	if markers := versionMarkers(t, hist); len(markers) != 0 {
		t.Fatalf("fixture markers = %v, want none", markers)
	}
	if seen := replayTick(t, hist); seen.batchLaunches != 1 {
		t.Errorf("replayed launches = %+v, want the one batch call the history recorded", seen)
	}
}

// TestRecordTickHistories records tick_history.json against an in-process
// Temporal server, writing it into the test's undeclared outputs:
//
//	bazel test //modules/screentest/touchless:touchless_test \
//	  --test_filter=TestRecordTickHistories \
//	  --test_env=TOUCHLESS_TICK_REPLAY_RECORD=1
//
// tick_history_retired_gates.json is as this recorder wrote it on the code
// from before those gates were retired, so it cannot be recorded again. A
// change behind a new version gate still replays tick_history.json, so a
// failure there is a command change without a gate, never a reason to record
// it again; record it again only once a gate's retirement stops it replaying
func TestRecordTickHistories(t *testing.T) {
	if os.Getenv(tickReplayRecordEnvVar) == "" {
		t.Skipf("set %s to record tick histories", tickReplayRecordEnvVar)
	}
	dir := os.Getenv("TEST_UNDECLARED_OUTPUTS_DIR")
	if dir == "" {
		t.Fatal("recording writes to TEST_UNDECLARED_OUTPUTS_DIR; run it under bazel test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	server, err := temporaltest.StartServer(ctx, slogt.New(t), temporaltest.WithFastScheduling())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Shutdown)
	// a fixed identity keeps the recording machine's name out of the history
	const identity = "touchless-tick-replay"
	client, err := temporalclient.Dial(temporalclient.Options{HostPort: server.GetAddress(), Namespace: "default", Identity: identity})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	const file = "tick_history.json"
	queue := "touchless-tick-replay-" + file
	w := worker.New(client, queue, worker.Options{Identity: identity})
	var seen tickReplayObservation
	w.RegisterWorkflowWithOptions(tickReplayWorkflow(liveScope(t), &seen), workflow.RegisterOptions{Name: tickReplayWorkflowName})
	w.RegisterActivityWithOptions(func(context.Context, printActivityArgs) error { return nil }, activity.RegisterOptions{Name: builtinsPrintActivity})
	for _, name := range tickReplayBoundaries {
		w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "touchless_replay/" + name})
	}
	if err = w.Start(); err != nil {
		t.Fatal(err)
	}
	run, err := client.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{ID: "touchless-tick-replay", TaskQueue: queue}, tickReplayWorkflowName)
	if err != nil {
		t.Fatal(err)
	}
	if err = run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	w.Stop()
	if seen.runErr != nil || seen.phaseErrors > 0 {
		t.Fatalf("recorded tick failed: %v, %d phase errors", seen.runErr, seen.phaseErrors)
	}
	hist := &historypb.History{}
	iter := client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, nextErr := iter.Next()
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		// the sticky queue is named for the recording machine, and replay never reads it
		if queue := event.GetWorkflowTaskScheduledEventAttributes().GetTaskQueue(); queue.GetKind() == enumspb.TASK_QUEUE_KIND_STICKY {
			queue.Name = queue.GetNormalName() + "-sticky"
		}
		hist.Events = append(hist.Events, event)
	}
	data, err := temporalproto.CustomJSONMarshalOptions{Indent: "  "}.Marshal(hist)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, file), data, 0o600); err != nil {
		t.Fatal(err)
	}
}
