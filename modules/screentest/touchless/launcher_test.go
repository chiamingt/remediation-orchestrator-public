// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the launcher wrapper: tag composition, the all-or-nothing gate,
// and producer-bug refusals
package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

func launchRequest() LaunchRequest {
	return LaunchRequest{
		Nodes: []NodeRef{
			{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "d001", Rack: "d001-r1"},
			{DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "d001", Rack: "d001-r2"},
		},
		TestScriptName:   "screen_test",
		TestWorkflowName: "snst",
		Phase:            pipeline.PhaseSNST,
		RunTags:          []string{string(pipeline.PhaseSNST), "d001", "tick-tag"},
		MinLaunchable:    2,
	}
}

// fakeCluster's launch shares the real launcher's producer-bug check rather
// than restating it, so a malformed request is refused identically whether
// a test drives it through screentestLauncher or the world fake
func TestFakeClusterLaunchSharesProducerBugCheck(t *testing.T) {
	cluster := newFakeCluster()
	req := launchRequest()
	req.Nodes = nil
	if _, err := cluster.launch(req); err == nil {
		t.Error("fakeCluster.launch dispatched a request with no nodes")
	}
}

func TestLauncherPropagatesPipelineRunErrors(t *testing.T) {
	fake := &fakeScreentest{pipelineRunErr: errBoom}
	if _, err := newScreentestLauncher(fake, validBindings()).GetOrCreatePipelineRun(nil, liveScope(t)); err == nil {
		t.Error("a pipeline-run mint failure was swallowed")
	}
}

// each lookup records the whole script in history
func TestLauncherResolvesEachTestOncePerTick(t *testing.T) {
	fake := &fakeScreentest{}
	launcher := newScreentestLauncher(fake, validBindings())
	snst := suite{ScriptName: "screen_test", WorkflowName: "snst"}
	mnst := suite{ScriptName: "screen_test", WorkflowName: "mnst"}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		if err := launcher.ResolveTest(ctx, pipeline.PhaseSNST, snst); err != nil {
			return err
		}
		for range 2 {
			if err := launcher.ResolveTest(ctx, pipeline.PhaseMNST, mnst); err != nil {
				return err
			}
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	if want := []string{"screen_test/snst", "screen_test/mnst"}; !slices.Equal(fake.resolves, want) {
		t.Errorf("lookups = %v, want each test once: %v", fake.resolves, want)
	}
}

func TestLauncherPropagatesResolveErrors(t *testing.T) {
	fake := &fakeScreentest{resolveErr: errBoom}
	launcher := newScreentestLauncher(fake, validBindings())
	var resolveErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		resolveErr = launcher.ResolveTest(ctx, pipeline.PhaseSNST, suite{ScriptName: "screen_test", WorkflowName: "snst"})
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	err := resolveErr
	if err == nil || !strings.Contains(err.Error(), "screen_test/snst") {
		t.Errorf("ResolveTest error = %v, want the lookup failure naming the test", err)
	}
}

func TestLauncherValidatesDispatchContractBindingBeforeLaunch(t *testing.T) {
	identity := testIdentity{scriptName: "screen.star", workflowName: "dispatch"}
	cases := []struct {
		name               string
		declaredLaunchArgs []string
		invocations        []specInvocation
		wantErrorSubstring string
	}{
		{name: "legacy validator and suite", wantErrorSubstring: ""},
		{
			name:               "dispatch validator and suite",
			declaredLaunchArgs: []string{sharedresultstore.DispatchContractLaunchArg},
			invocations:        []specInvocation{{}},
		},
		{
			name:               "invocations without dispatch validator",
			invocations:        []specInvocation{{}},
			wantErrorSubstring: "does not declare launch argument",
		},
		{
			name:               "dispatch validator without invocations",
			declaredLaunchArgs: []string{sharedresultstore.DispatchContractLaunchArg},
			wantErrorSubstring: "declares no invocations",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeScreentest{
				declaredLaunchArgs: map[testIdentity][]string{identity: tc.declaredLaunchArgs},
			}
			launcher := newScreentestLauncher(fake, validBindings())
			test := suite{
				ScriptName:   identity.scriptName,
				WorkflowName: identity.workflowName,
				Invocations:  tc.invocations,
			}
			var resolveErr error
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			testWf := func(ctx workflow.Context) error {
				resolveErr = launcher.ResolveTest(ctx, pipeline.PhaseSNST, test)
				return nil
			}
			env.RegisterWorkflow(testWf)
			env.ExecuteWorkflow(testWf)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("test workflow: %v", err)
			}
			if tc.wantErrorSubstring == "" {
				if resolveErr != nil {
					t.Fatalf("ResolveTest: %v", resolveErr)
				}
				return
			}
			if resolveErr == nil || !strings.Contains(resolveErr.Error(), tc.wantErrorSubstring) {
				t.Errorf("ResolveTest error = %v, want %q", resolveErr, tc.wantErrorSubstring)
			}
		})
	}
}

// the launcher hands the request's domain and rack and its nodes' ids and
// hostnames to the store under the engine's identity, and scopes a dispatch
// suite's cutoff to the phase name its history records
func TestLauncherPassesTheResetRequestThrough(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase pipeline.PhaseType
		test  suite
		want  pipeline.Validator
	}{
		{"plain suite", pipeline.PhaseSNST, suite{ScriptName: "st", WorkflowName: "snst"}, pipeline.Validator{ScriptName: "st", WorkflowName: "snst"}},
		{
			"dispatch suite", pipeline.PhaseMNST,
			suite{ScriptName: "dispatch", WorkflowName: "validator", Invocations: []specInvocation{{}}},
			pipeline.Validator{ScriptName: "dispatch", WorkflowName: "validator", PhaseName: "MNST"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeScreentest{}
			launcher := newScreentestLauncher(fake, validBindings())
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var resetErr error
			wf := func(ctx workflow.Context) error {
				resetErr = launcher.ResetPhaseTest(ctx, liveScope(t), ResetPhaseTestRequest{
					Phase: tc.phase, Test: tc.test,
					Nodes: []NodeRef{
						{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "dom1", Rack: "r1"},
						{DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "dom1", Rack: "r1"},
					},
					DomainName: "dom1", RackName: "r1",
				})
				return nil
			}
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf)
			if err := env.GetWorkflowError(); err != nil || resetErr != nil {
				t.Fatalf("reset: %v / %v", err, resetErr)
			}
			if len(fake.storeResetCalls) != 1 {
				t.Fatalf("resets = %+v, want one", fake.storeResetCalls)
			}
			got := fake.storeResetCalls[0]
			if got.DomainName != "dom1" || got.RackName != "r1" || got.CreatedBy != touchlessEngineIdentity {
				t.Errorf("reset = %+v, want domain dom1 rack r1 under the engine's identity", got)
			}
			if !slices.Equal(got.DatacenterNodeIDs, []string{"d-n1", "d-n2"}) || got.DatacenterNodeHostnames["d-n2"] != "n2" {
				t.Errorf("reset = %+v, want the unit's ids and hostnames", got)
			}
			if wantTests := []pipeline.Validator{tc.want}; !slices.Equal(got.Tests, wantTests) {
				t.Errorf("reset tests = %+v, want %+v", got.Tests, wantTests)
			}
		})
	}
}

// launchAllInWorkflow resolves every request's test, then sends each batch
// as its own LaunchAll call within one tick
func launchAllInWorkflow(t *testing.T, l *screentestLauncher, batches ...[]LaunchRequest) [][]LaunchAnswer {
	t.Helper()
	var answers [][]LaunchAnswer
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		for _, reqs := range batches {
			for _, req := range reqs {
				if err := l.ResolveTest(ctx, req.Phase, req.suite()); err != nil {
					return err
				}
			}
			answers = append(answers, l.LaunchAll(ctx, liveScope(t), reqs, 5))
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	return answers
}

// every writer of a run's recorded phase name and every reader of it answer
// through recordedPhaseName: the launch call, the evidence reads and the
// reset key agree, for a dispatch suite and for a plain suite
func TestRecordedPhaseNameWritersMatchReaders(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		req  LaunchRequest
		fake func() *fakeScreentest
		want string
	}{
		{"dispatch suite", dispatchRequest(), dispatchFake, string(pipeline.PhaseSNST)},
		{"plain suite", launchRequest(), func() *fakeScreentest { return &fakeScreentest{} }, ""},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := recordedPhaseName(tc.req.Phase, tc.req.suite()); got != tc.want {
				t.Fatalf("recordedPhaseName = %q, want %q", got, tc.want)
			}
			batch := tc.fake()
			launchAllInWorkflow(t, newScreentestLauncher(batch, validBindings()), []LaunchRequest{tc.req})
			if len(batch.batchCalls) != 1 || len(batch.batchCalls[0].Requests) != 1 || batch.batchCalls[0].Requests[0].PhaseName != tc.want {
				t.Errorf("batch calls = %+v, want phase name %q", batch.batchCalls, tc.want)
			}
			reads := &fakeScreentest{}
			reader := newPipelineEvidence(reads, fakeHistoryModule{}, locateByName)
			if _, err := reader.ReadTestStatuses(nil, liveScope(t), tc.req.Phase, tc.req.suite(), tc.req.Nodes); err != nil {
				t.Fatalf("ReadTestStatuses: %v", err)
			}
			if _, err := reader.RunParticipants(nil, liveScope(t), tc.req.Phase, tc.req.suite()); err != nil {
				t.Fatalf("RunParticipants: %v", err)
			}
			if len(reads.statusCalls) != 1 || reads.statusCalls[0].PhaseName != tc.want ||
				len(reads.participantCalls) != 1 || reads.participantCalls[0].PhaseName != tc.want {
				t.Errorf("reads = %+v / %+v, want phase name %q", reads.statusCalls, reads.participantCalls, tc.want)
			}
			resets := &fakeScreentest{}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var resetErr error
			wf := func(ctx workflow.Context) error {
				resetErr = newScreentestLauncher(resets, validBindings()).ResetPhaseTest(ctx, liveScope(t), ResetPhaseTestRequest{
					Phase: tc.req.Phase, Test: tc.req.suite(), Nodes: tc.req.Nodes, DomainName: "d001",
				})
				return nil
			}
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf)
			if err := env.GetWorkflowError(); err != nil || resetErr != nil {
				t.Fatalf("reset: %v / %v", err, resetErr)
			}
			if len(resets.storeResetCalls) != 1 || len(resets.storeResetCalls[0].Tests) != 1 || resets.storeResetCalls[0].Tests[0].PhaseName != tc.want {
				t.Errorf("resets = %+v, want key %q", resets.storeResetCalls, tc.want)
			}
		})
	}
}

func dispatchRequest() LaunchRequest {
	test := sharedValidatorTest()
	req := launchRequest()
	req.TestScriptName, req.TestWorkflowName = test.ScriptName, test.WorkflowName
	req.Invocations, req.Group = test.Invocations, "rack-a"
	return req
}

func dispatchFake() *fakeScreentest {
	return &fakeScreentest{declaredLaunchArgs: map[testIdentity][]string{
		{scriptName: "example.star", workflowName: "dispatch"}: {sharedresultstore.DispatchContractLaunchArg},
	}}
}

// every request names its phase and the pipeline, and a dispatch request its
// phase's invocations and a launch sequence that keeps counting across the tick's calls
func TestLauncherLaunchAllBuildsTheBatchCall(t *testing.T) {
	t.Parallel()
	fake := dispatchFake()
	request := dispatchRequest()
	const config = `{"execution":{"parallelism":8}}`
	request.FrameworkConfig = []byte(config)
	launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()),
		[]LaunchRequest{request, request},
		[]LaunchRequest{request},
	)

	if len(fake.batchCalls) != 2 {
		t.Fatalf("batch calls = %d, want one per LaunchAll", len(fake.batchCalls))
	}
	first := fake.batchCalls[0]
	if first.StaggerSeconds != 5 || first.StartedEarlier || first.DispatchSender != dispatchSenderTouchless {
		t.Errorf("call = %+v, want the stagger, start and sender relayed", first)
	}
	if len(first.DispatchInvocations) != 1 || len(first.DispatchInvocations[string(pipeline.PhaseSNST)]) == 0 {
		t.Errorf("invocations = %v, want one set keyed by the phase", first.DispatchInvocations)
	}
	var sequences []uint64
	for _, call := range fake.batchCalls {
		for _, req := range call.Requests {
			if req.Phase != pipeline.PhaseSNST || req.Group != "rack-a" || req.WorkflowIDPipelineName != liveScope(t).RunSelectionTag() {
				t.Errorf("request = %+v, want its phase, group and the pipeline's registry name", req)
			}
			if req.MaxParallelTests != defaultMaxParallelTests || !slices.Equal(req.Tags, []string{liveScope(t).RunSelectionTag(), string(pipeline.PhaseSNST), "d001", "tick-tag"}) {
				t.Errorf("request = %+v, want the configured parallelism and the pipeline's tags", req)
			}
			// the run records its phase's name, which also joins the request to its invocations
			if req.Dispatch == nil || req.PhaseName != string(req.Phase) || len(call.DispatchInvocations[req.Dispatch.InvocationsKey]) == 0 ||
				!slices.Equal(req.Dispatch.DatacenterNodeIDs, []string{"d-n1", "d-n2"}) {
				t.Errorf("request = %+v, want a dispatch recording its phase and naming its invocations and node IDs", req)
				continue
			}
			if got := string(req.Dispatch.FrameworkConfig); got != config {
				t.Errorf("request framework_config = %s, want %s", got, config)
			}
			sequences = append(sequences, req.Dispatch.LaunchSequence)
		}
	}
	if !slices.Equal(sequences, []uint64{1, 2, 3}) {
		t.Errorf("launch sequences = %v, want them unique across the tick's calls", sequences)
	}
}

// the batch path carries the configured framework the serial path names in its contract
func TestLauncherLaunchAllCarriesTheFrameworkName(t *testing.T) {
	t.Parallel()
	fake := dispatchFake()
	request := dispatchRequest()
	request.FrameworkName = "example-framework"
	launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{request})

	req := fake.batchCalls[0].Requests[0]
	if req.Dispatch == nil || req.Dispatch.FrameworkName != "example-framework" {
		t.Errorf("request dispatch = %+v, want framework name example-framework", req.Dispatch)
	}
}

func TestLauncherLaunchAllLeavesAPlainLaunchUnscoped(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{launchRequest()})

	req := fake.batchCalls[0].Requests[0]
	if req.Dispatch != nil || req.PhaseName != "" || fake.batchCalls[0].DispatchInvocations != nil {
		t.Errorf("request = %+v, want no dispatch or suite on a plain launch", req)
	}
}

func TestLauncherLaunchAllMapsEachResultKind(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{batchResults: []pipeline.LaunchScreenTestResult{
		{Kind: pipeline.LaunchScreenTestLaunched, WorkflowID: "w1"},
		{Kind: pipeline.LaunchScreenTestPartial, Accepted: []string{"n1"}, WorkflowID: "w2"},
		{Kind: pipeline.LaunchScreenTestRefused, Accepted: []string{"n1"}},
		{Kind: pipeline.LaunchScreenTestRefused},
		{Kind: pipeline.LaunchScreenTestErrored, Error: "gate failed"},
		{Kind: pipeline.LaunchScreenTestUnknown, Error: "start timed out"},
		{Kind: "later"},
	}}
	reqs := make([]LaunchRequest, len(fake.batchResults))
	for i := range reqs {
		reqs[i] = launchRequest()
	}
	answers := launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), reqs)[0]

	both := []string{"n1", "n2"}
	for i, want := range []LaunchAnswer{
		{Outcome: LaunchOutcome{WorkflowID: "w1", Launched: both}},
		{Outcome: LaunchOutcome{WorkflowID: "w2", Launched: []string{"n1"}}},
		{Outcome: refusedOutcome(both, []string{"n1"})},
		{Outcome: refusedOutcome(both, nil)},
		{Err: errors.New("gate failed")},
		{Outcome: LaunchOutcome{Unknown: true, Launched: both, Reason: "start timed out"}},
		{Outcome: LaunchOutcome{Unknown: true, Launched: both, Reason: `launch answered unrecognized result kind "later"`}},
	} {
		got := answers[i]
		if !reflect.DeepEqual(got.Outcome, want.Outcome) || fmt.Sprint(got.Err) != fmt.Sprint(want.Err) {
			t.Errorf("answer %d = %+v, want %+v", i, got, want)
		}
	}
	if blocked := answers[3].Outcome.Blocked; !slices.Equal(blocked, both) {
		t.Errorf("refusal with no accepted nodes blocked %v, want every requested node", blocked)
	}
}

func TestLauncherLaunchAllTreatsACountMismatchAsUnknown(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{batchResults: []pipeline.LaunchScreenTestResult{{Kind: pipeline.LaunchScreenTestLaunched}}}
	answers := launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{launchRequest(), launchRequest()})[0]

	for i, answer := range answers {
		if !answer.Outcome.Unknown || len(answer.Outcome.Launched) != 2 {
			t.Errorf("answer %d = %+v, want unknown on every requested node", i, answer)
		}
	}
}

// a request the wrapper refuses never reaches the call, and its neighbours still do
func TestLauncherLaunchAllAnswersARefusedRequestWithoutSendingIt(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	unnamed := launchRequest()
	unnamed.Phase = ""
	answers := launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{unnamed, launchRequest()})[0]

	if answers[0].Err == nil || answers[1].Err != nil || len(answers[1].Outcome.Launched) != 2 {
		t.Errorf("answers = %+v, want the phaseless request refused and the other launched", answers)
	}
	if len(fake.batchCalls) != 1 || len(fake.batchCalls[0].Requests) != 1 {
		t.Errorf("batch calls = %+v, want only the valid request sent", fake.batchCalls)
	}
}

// a request for a test this tick never resolved is refused unsent, and a
// resolved request in the same call still launches
func TestLauncherLaunchAllRefusesAnUnresolvedTestWithoutSendingIt(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	launcher := newScreentestLauncher(fake, validBindings())
	resolved := launchRequest()
	unresolved := launchRequest()
	unresolved.TestWorkflowName = "mnst"
	var answers []LaunchAnswer
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		if err := launcher.ResolveTest(ctx, resolved.Phase, resolved.suite()); err != nil {
			return err
		}
		answers = launcher.LaunchAll(ctx, liveScope(t), []LaunchRequest{unresolved, resolved}, 5)
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}

	if len(answers) != 2 || answers[0].Err == nil || !strings.Contains(answers[0].Err.Error(), "never resolved") {
		t.Fatalf("answers = %+v, want the unresolved request refused as never resolved", answers)
	}
	if answers[1].Err != nil || len(answers[1].Outcome.Launched) != 2 {
		t.Errorf("answer = %+v, want the resolved request launched", answers[1])
	}
	if len(fake.batchCalls) != 1 || len(fake.batchCalls[0].Requests) != 1 || fake.batchCalls[0].Requests[0].WorkflowName != "snst" {
		t.Errorf("batch calls = %+v, want only the resolved request sent", fake.batchCalls)
	}
}
