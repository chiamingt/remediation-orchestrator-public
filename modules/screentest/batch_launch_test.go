// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

const (
	launchTestActivity   = "screentest/" + launchScreenTestsActivityName
	launchTestTenantID   = "tenant-a"
	launchTestTenantUUID = "f9915584-3ed1-4187-a027-0e233613290e"
)

var launchTestEpoch = time.Unix(1700000000, 0)

// launchHarness fakes everything the batch launcher reaches: the registered
// test, its gate, the Temporal client behind the real tenant executor, the
// dispatch builder, the stagger sleep and the launcher's clock. Starts are
// keyed by their first node, which every test keeps distinct
type launchHarness struct {
	t       *testing.T
	gate    func(script string, hostnames []string) ([]string, error)
	loadErr map[string]error
	// hangLoad holds a load of these scripts until its context ends
	hangLoad    map[string]bool
	loadTimeout time.Duration
	startErr    map[string]error
	sleepErr    error
	gateTimeout time.Duration
	// startTimeout at zero takes launchStartBudget
	startTimeout time.Duration
	// hangStart holds a start on these first nodes until its context ends
	hangStart map[string]bool
	// tick advances the clock on every read; without it only sleeps move it
	tick bool

	mu        sync.Mutex
	clock     time.Time
	loads     map[string]int
	gated     []string
	gateClock map[string]time.Time
	events    []string
	starts    []client.StartWorkflowOptions
	startArgs []ScreenTestOptions
	running   map[string]bool
	sleeps    []time.Duration
}

func newLaunchHarness(t *testing.T) *launchHarness {
	return &launchHarness{
		t:         t,
		gate:      func(_ string, hostnames []string) ([]string, error) { return hostnames, nil },
		loads:     map[string]int{},
		running:   map[string]bool{},
		gateClock: map[string]time.Time{},
		clock:     launchTestEpoch,
		tick:      true,
	}
}

// launchTestScriptID is the script version every test load reports
var launchTestScriptID = uuid.MustParse("5c1d3a52-6b0e-4f7e-9a8d-2f4e1b7c9d03")

func launchTestOptions() *screenTestOptions {
	return &screenTestOptions{
		ScriptID:     launchTestScriptID,
		LaunchArgs:   map[string]any{sharedresultstore.DispatchContractLaunchArg: "template", "mode": "fast"},
		PhaseConfigs: []*FixedPhaseConfig{{PhaseName: "Contract", PhaseType: fixedPhaseTypeSingle}},
		NodeLockMode: NodeLockAllOrNothing,
	}
}

func (h *launchHarness) launcher(executor *workflowexec.TenantExecutor) *screenTestBatchLauncher {
	gateTimeout := h.gateTimeout
	if gateTimeout == 0 {
		gateTimeout = launchGateTimeout
	}
	startTimeout := h.startTimeout
	if startTimeout == 0 {
		startTimeout = launchStartBudget
	}
	loadTimeout := h.loadTimeout
	if loadTimeout == 0 {
		loadTimeout = launchStartBudget
	}
	return &screenTestBatchLauncher{
		loadTest: func(ctx context.Context, scriptName, entrypointName string) (*launchableScreenTest, error) {
			h.mu.Lock()
			h.loads[scriptName+"/"+entrypointName]++
			h.mu.Unlock()
			if h.hangLoad[scriptName] {
				// bounded, so a missing deadline fails the assertion instead of hanging
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(5 * time.Second):
					return nil, errors.New("load was never given a deadline")
				}
			}
			if err := h.loadErr[scriptName]; err != nil {
				return nil, err
			}
			return &launchableScreenTest{
				gate: func(_ context.Context, hostnames []string) ([]string, error) {
					h.mu.Lock()
					h.gated = append(h.gated, strings.Join(hostnames, ","))
					h.events = append(h.events, "gate:"+hostnames[0])
					h.gateClock[hostnames[0]] = h.clock
					h.mu.Unlock()
					return h.gate(scriptName, hostnames)
				},
				options: launchTestOptions(),
			}, nil
		},
		executor: executor,
		temporalClient: func(context.Context) client.Client {
			return &mockTemporalClient{Client: mocks.NewClient(h.t), ExecuteWorkflowFunc: h.execute}
		},
		taskQueue:               "screen-queue",
		defaultMaxParallelTests: func() int { return 7 },
		loadTimeout:             loadTimeout,
		gateTimeout:             gateTimeout,
		startTimeout:            startTimeout,
		sleep: func(_ context.Context, d time.Duration) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.sleeps = append(h.sleeps, d)
			h.events = append(h.events, "sleep")
			h.clock = h.clock.Add(d)
			return h.sleepErr
		},
		now: func() time.Time {
			h.mu.Lock()
			defer h.mu.Unlock()
			now := h.clock
			if h.tick {
				h.clock = h.clock.Add(time.Second)
			}
			return now
		},
	}
}

// execute answers like the frontend: an ID already running is refused when
// the start asks for that, and otherwise handed back as the existing run
func (h *launchHarness) execute(ctx context.Context, options client.StartWorkflowOptions, workflowType any, args ...any) (client.WorkflowRun, error) {
	if workflowType != ScreenTestOrchestrationWorkflowName || len(args) != 1 {
		h.t.Errorf("start = (%v, %d args), want the orchestration workflow with its options", workflowType, len(args))
	}
	started := args[0].(ScreenTestOptions)
	key := started.NodeSelection.ExplicitNodes[0]
	if h.hangStart[key] {
		// bounded, so a missing deadline fails the assertion instead of hanging
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return nil, errors.New("start was never given a deadline")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.starts = append(h.starts, options)
	h.startArgs = append(h.startArgs, started)
	h.events = append(h.events, "start:"+key)
	if err := h.startErr[key]; err != nil {
		return nil, err
	}
	if h.running[options.ID] && options.WorkflowExecutionErrorWhenAlreadyStarted {
		return nil, fmt.Errorf("workflow %s already started", options.ID)
	}
	h.running[options.ID] = true
	run := mocks.NewWorkflowRun(h.t)
	run.On("GetID").Return(options.ID)
	run.On("GetRunID").Return("run-" + options.ID)
	return run, nil
}

func (h *launchHarness) startedID(firstNode string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, start := range h.starts {
		if h.startArgs[i].NodeSelection.ExplicitNodes[0] == firstNode {
			return start.ID
		}
	}
	h.t.Fatalf("no start on %s", firstNode)
	return ""
}

func runLaunchActivity(t *testing.T, launcher *screenTestBatchLauncher, background context.Context, args launchScreenTestsArgs) ([]pipeline.LaunchScreenTestResult, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	if background != nil {
		env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: background})
	}
	env.RegisterActivityWithOptions(launcher.run, activity.RegisterOptions{Name: launchTestActivity})
	value, err := env.ExecuteActivity(launchTestActivity, args)
	if err != nil {
		return nil, err
	}
	var out launchScreenTestsResult
	if err := value.Get(&out); err != nil {
		t.Fatalf("decode launch result: %v", err)
	}
	return out.Results, nil
}

func launchTestRequest(group string, hostnames ...string) pipeline.LaunchScreenTestRequest {
	return pipeline.LaunchScreenTestRequest{
		Group: group, Phase: "SNST", ScriptName: "screen.star", WorkflowName: "check",
		Hostnames: hostnames, MinLaunchable: len(hostnames),
		Tags: []string{"pipeline-test"}, MaxParallelTests: 4,
	}
}

func TestLaunchScreenTestsAnswersEachRequestOnItsOwn(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.gate = func(_ string, hostnames []string) ([]string, error) {
		switch hostnames[0] {
		case "subset-a":
			return []string{"subset-b"}, nil
		case "refused-a":
			return []string{"refused-a"}, nil
		case "gate-error":
			return nil, errors.New("gate exploded")
		case "foreign":
			return []string{"elsewhere"}, nil
		case "twice-a":
			return []string{"twice-a", "twice-a"}, nil
		}
		return hostnames, nil
	}
	h.startErr = map[string]error{"start-error": errors.New("frontend unavailable")}
	partial := launchTestRequest("subset", "subset-a", "subset-b")
	partial.MinLaunchable = 1
	badTag := launchTestRequest("bad-tag", "bad-tag")
	badTag.Tags = []string{"not a tag!"}
	badArgs := launchTestRequest("args-error", "args-error")
	badArgs.PhaseName = "empty-suite"
	badArgs.Dispatch = &pipeline.LaunchScreenTestDispatch{LaunchSequence: 1, DatacenterNodeIDs: []string{"id-args"}, InvocationsKey: "suite"}
	noPhase := launchTestRequest("no-phase", "no-phase")
	noPhase.Phase = ""
	requests := []pipeline.LaunchScreenTestRequest{
		launchTestRequest("full", "full-a", "full-b"),
		partial,
		launchTestRequest("refused", "refused-a", "refused-b"),
		launchTestRequest("gate-error", "gate-error"),
		badTag,
		launchTestRequest("start-error", "start-error"),
		badArgs,
		launchTestRequest("foreign", "foreign"),
		launchTestRequest("twice", "twice-a", "twice-b"),
		noPhase,
		launchTestRequest("last", "last-a"),
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		RunID:               "11111111-1111-1111-1111-111111111111",
		DispatchSender:      "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"suite": nil},
		Requests:            requests,
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	type want struct {
		kind      pipeline.LaunchScreenTestResultKind
		accepted  []string
		startedOn string
		// attemptedOn names a start that failed after it was sent
		attemptedOn string
		err         string
	}
	wants := []want{
		{kind: pipeline.LaunchScreenTestLaunched, startedOn: "full-a"},
		{kind: pipeline.LaunchScreenTestPartial, accepted: []string{"subset-b"}, startedOn: "subset-b"},
		{kind: pipeline.LaunchScreenTestRefused, accepted: []string{"refused-a"}},
		{kind: pipeline.LaunchScreenTestErrored, err: "gate exploded"},
		{kind: pipeline.LaunchScreenTestErrored, err: "not a tag!"},
		{kind: pipeline.LaunchScreenTestUnknown, attemptedOn: "start-error", err: "frontend unavailable"},
		{kind: pipeline.LaunchScreenTestErrored, err: "carries no invocations"},
		{kind: pipeline.LaunchScreenTestErrored, err: `"elsewhere"`},
		{kind: pipeline.LaunchScreenTestErrored, err: `"twice-a" twice`},
		{kind: pipeline.LaunchScreenTestErrored, err: "launching phase is required"},
		{kind: pipeline.LaunchScreenTestLaunched, startedOn: "last-a"},
	}
	if len(results) != len(wants) {
		t.Fatalf("results = %d, want one per request (%d)", len(results), len(wants))
	}
	for i, w := range wants {
		got := results[i]
		if got.Kind != w.kind || !slices.Equal(got.Accepted, w.accepted) {
			t.Errorf("result %d = %+v, want %s accepting %v", i, got, w.kind, w.accepted)
		}
		if w.err != "" && (!strings.Contains(got.Error, w.err) || !strings.Contains(got.Error, requests[i].Group)) {
			t.Errorf("result %d error = %q, want it to name group %s and %q", i, got.Error, requests[i].Group, w.err)
		}
		if w.err == "" && got.Error != "" {
			t.Errorf("result %d error = %q, want none", i, got.Error)
		}
		wantID, wantRun := "", ""
		if w.startedOn != "" {
			wantID = h.startedID(w.startedOn)
			wantRun = "run-" + wantID
		}
		if w.attemptedOn != "" {
			// the start was sent, so the caller gets the ID it may be running under
			wantID = h.startedID(w.attemptedOn)
		}
		if got.WorkflowID != wantID || got.RunID != wantRun {
			t.Errorf("result %d execution = (%q, %q), want (%q, %q)", i, got.WorkflowID, got.RunID, wantID, wantRun)
		}
	}
	var started []string
	for _, start := range h.startArgs {
		started = append(started, start.NodeSelection.ExplicitNodes[0])
	}
	if wantStarts := []string{"full-a", "subset-b", "start-error", "last-a"}; !slices.Equal(started, wantStarts) {
		t.Errorf("starts = %v, want %v: a refusal or an earlier failure never starts", started, wantStarts)
	}
	if slices.Contains(h.gated, "bad-tag") {
		t.Error("a request with an invalid tag reached the gate")
	}
}

func TestLaunchScreenTestsLoadsEachTestOnce(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.loadErr = map[string]error{"broken.star": errors.New("script missing")}
	var requests []pipeline.LaunchScreenTestRequest
	for i, script := range []string{"alpha.star", "beta.star", "broken.star", "alpha.star", "beta.star", "broken.star"} {
		req := launchTestRequest(fmt.Sprintf("g%d", i), fmt.Sprintf("node-%d", i))
		req.ScriptName = script
		requests = append(requests, req)
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{Requests: requests})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	entrypoint := createEntrypointName("check")
	wantLoads := map[string]int{"alpha.star/" + entrypoint: 1, "beta.star/" + entrypoint: 1, "broken.star/" + entrypoint: 1}
	if !maps.Equal(h.loads, wantLoads) {
		t.Errorf("loads = %v, want each test loaded once per call: %v", h.loads, wantLoads)
	}
	for i, result := range results {
		wantKind := pipeline.LaunchScreenTestLaunched
		if requests[i].ScriptName == "broken.star" {
			wantKind = pipeline.LaunchScreenTestErrored
			if !strings.Contains(result.Error, "script missing") {
				t.Errorf("result %d error = %q, want the load error", i, result.Error)
			}
		}
		if result.Kind != wantKind {
			t.Errorf("result %d kind = %s, want %s", i, result.Kind, wantKind)
		}
	}
}

// One rule set paces a phase's starts, whether its requests share a call or
// span several: wait only once a start may have happened, wait before the
// gate, and let that wait keep two starts' names apart
func TestLaunchScreenTestsPacing(t *testing.T) {
	t.Parallel()
	refused := launchTestRequest("refused", "refused-a", "refused-b")
	gateError := launchTestRequest("gate-error", "gate-error")
	startError := launchTestRequest("start-error", "start-error")
	badTag := launchTestRequest("bad-tag", "bad-tag")
	badTag.Tags = []string{"not a tag!"}
	withinCall := []struct {
		name           string
		startedEarlier bool
		stagger        int
		requests       []pipeline.LaunchScreenTestRequest
		// fixedClock leaves only the stagger to move the launcher's clock
		fixedClock      bool
		wantEvents      []string
		wantSleeps      []time.Duration
		wantGateClock   map[string]time.Duration
		wantDistinctIDs bool
	}{
		{
			name:     "nothing waits before the first start, everything gated after it does",
			stagger:  5,
			requests: []pipeline.LaunchScreenTestRequest{refused, gateError, launchTestRequest("a", "a"), refused, gateError, launchTestRequest("b", "b")},
			wantEvents: []string{
				"gate:refused-a", "gate:gate-error", "gate:a", "start:a",
				"sleep", "gate:refused-a", "sleep", "gate:gate-error", "sleep", "gate:b", "start:b",
			},
			wantSleeps: []time.Duration{5 * time.Second, 5 * time.Second, 5 * time.Second},
		},
		{
			name:       "an unknown start paces the next",
			stagger:    5,
			requests:   []pipeline.LaunchScreenTestRequest{startError, launchTestRequest("a", "a")},
			wantEvents: []string{"gate:start-error", "start:start-error", "sleep", "gate:a", "start:a"},
			wantSleeps: []time.Duration{5 * time.Second},
		},
		{
			name:       "a malformed request fails without waiting",
			stagger:    5,
			requests:   []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), badTag, launchTestRequest("b", "b")},
			wantEvents: []string{"gate:a", "start:a", "sleep", "gate:b", "start:b"},
			wantSleeps: []time.Duration{5 * time.Second},
		},
		{
			name:           "a start in an earlier call paces the first request",
			startedEarlier: true,
			stagger:        5,
			requests:       []pipeline.LaunchScreenTestRequest{refused, launchTestRequest("a", "a")},
			wantEvents:     []string{"sleep", "gate:refused-a", "sleep", "gate:a", "start:a"},
			wantSleeps:     []time.Duration{5 * time.Second, 5 * time.Second},
		},
		{
			name:           "no stagger never sleeps",
			startedEarlier: true,
			requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")},
			wantEvents:     []string{"gate:a", "start:a", "gate:b", "start:b"},
		},
		{
			name:           "a long stagger sleeps in heartbeat-sized slices",
			startedEarlier: true,
			stagger:        70,
			requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a")},
			wantEvents:     []string{"sleep", "sleep", "sleep", "gate:a", "start:a"},
			wantSleeps:     []time.Duration{30 * time.Second, 30 * time.Second, 10 * time.Second},
		},
		{
			name:          "the gate sees the clock after the stagger",
			stagger:       3,
			fixedClock:    true,
			requests:      []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")},
			wantEvents:    []string{"gate:a", "start:a", "sleep", "gate:b", "start:b"},
			wantSleeps:    []time.Duration{3 * time.Second},
			wantGateClock: map[string]time.Duration{"a": 0, "b": 3 * time.Second},
		},
		{
			name:            "a one-second stagger keeps two starts' IDs apart",
			stagger:         1,
			fixedClock:      true,
			requests:        []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")},
			wantEvents:      []string{"gate:a", "start:a", "sleep", "gate:b", "start:b"},
			wantSleeps:      []time.Duration{time.Second},
			wantDistinctIDs: true,
		},
	}
	t.Run("within a call", func(t *testing.T) {
		t.Parallel()
		for _, tt := range withinCall {
			tt := tt
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				h := newLaunchHarness(t)
				h.tick = !tt.fixedClock
				h.gate = func(_ string, hostnames []string) ([]string, error) {
					switch hostnames[0] {
					case "refused-a":
						return nil, nil
					case "gate-error":
						return nil, errors.New("gate exploded")
					}
					return hostnames, nil
				}
				h.startErr = map[string]error{"start-error": errors.New("frontend unavailable")}
				results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
					StaggerSeconds: tt.stagger, StartedEarlier: tt.startedEarlier, Requests: tt.requests,
				})
				if err != nil {
					t.Fatalf("launch call: %v", err)
				}
				if !slices.Equal(h.events, tt.wantEvents) {
					t.Errorf("events = %v, want %v", h.events, tt.wantEvents)
				}
				if !slices.Equal(h.sleeps, tt.wantSleeps) {
					t.Errorf("sleeps = %v, want %v", h.sleeps, tt.wantSleeps)
				}
				for host, offset := range tt.wantGateClock {
					if got, want := h.gateClock[host], launchTestEpoch.Add(offset); !got.Equal(want) {
						t.Errorf("gate on %s saw %v, want %v: a start must act on a verdict taken after its stagger", host, got, want)
					}
				}
				if tt.wantDistinctIDs && (results[0].Kind != pipeline.LaunchScreenTestLaunched || results[1].Kind != pipeline.LaunchScreenTestLaunched ||
					results[0].WorkflowID == results[1].WorkflowID) {
					t.Errorf("results = %+v, want two launches under different IDs", results)
				}
			})
		}
	})

	// each request alone takes most of a call's byte budget, so every request
	// is its own call
	hostnames := make([]string, 0, 7000)
	for i := range 7000 {
		hostnames = append(hostnames, fmt.Sprintf("rack-%04d-node-%04d", i, i))
	}
	chunked := func(group string) pipeline.LaunchScreenTestRequest {
		return pipeline.LaunchScreenTestRequest{Group: group, Phase: "SNST", ScriptName: "screen.star", WorkflowName: "check", Hostnames: hostnames, MinLaunchable: 1, Tags: []string{E2ETouchlessPipelineTag}}
	}
	acrossChunks := []struct {
		name        string
		earlier     bool
		firstKind   pipeline.LaunchScreenTestResultKind
		firstFails  bool
		wantStarted []bool
	}{
		{name: "a call that failed may have started, so the next is paced", firstFails: true, wantStarted: []bool{false, true, true}},
		{name: "a start in the first call paces the next", firstKind: pipeline.LaunchScreenTestLaunched, wantStarted: []bool{false, true, true}},
		{name: "an unknown start in the first call paces the next", firstKind: pipeline.LaunchScreenTestUnknown, wantStarted: []bool{false, true, true}},
		{name: "a refusal leaves pacing unstarted", firstKind: pipeline.LaunchScreenTestRefused, wantStarted: []bool{false, false, false}},
		{name: "the caller's earlier start carries into the first call", earlier: true, firstKind: pipeline.LaunchScreenTestRefused, wantStarted: []bool{true, true, true}},
	}
	t.Run("across chunks", func(t *testing.T) {
		t.Parallel()
		for _, tt := range acrossChunks {
			tt := tt
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				var mu sync.Mutex
				call := 0
				_, calls, err := runLaunchWorkflow(t, pipeline.LaunchScreenTestsCall{
					StaggerSeconds: 3, StartedEarlier: tt.earlier,
					Requests: []pipeline.LaunchScreenTestRequest{chunked("a"), chunked("b"), chunked("c")},
				}, func(args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
					mu.Lock()
					call++
					first := call == 1
					mu.Unlock()
					if first && tt.firstFails {
						return nil, temporal.NewNonRetryableApplicationError("worker lost mid-call", "test", nil)
					}
					kind := pipeline.LaunchScreenTestRefused
					if first {
						kind = tt.firstKind
					}
					return &launchScreenTestsResult{Results: []pipeline.LaunchScreenTestResult{{Kind: kind}}}, nil
				})
				if err != nil {
					t.Fatalf("launch: %v", err)
				}
				var started []bool
				for _, record := range calls {
					if len(record.args.Requests) != 1 || record.args.StaggerSeconds != 3 {
						t.Errorf("call = %d requests at stagger %d, want one request per call at the phase's stagger", len(record.args.Requests), record.args.StaggerSeconds)
					}
					started = append(started, record.args.StartedEarlier)
				}
				if !slices.Equal(started, tt.wantStarted) {
					t.Errorf("calls' StartedEarlier = %v, want %v", started, tt.wantStarted)
				}
			})
		}
	})
}

func TestLaunchScreenTestsEndingContextFailsTheCall(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.sleepErr = context.Canceled
	_, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		StaggerSeconds: 5,
		Requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b"), launchTestRequest("c", "c")},
	})
	if err == nil || !strings.Contains(err.Error(), "stagger") {
		t.Fatalf("launch call error = %v, want the stagger's context error to fail the call", err)
	}
	if len(h.starts) != 1 {
		t.Errorf("starts = %d, want only the first, none after the context ended", len(h.starts))
	}
}

func TestLaunchScreenTestsRefusesARetriedCall(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.sleepErr = context.Canceled
	launcher := h.launcher(singleTenantWorkflowExecutor())
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	attempts := 0
	env.RegisterActivityWithOptions(func(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
		attempts++
		return launcher.run(ctx, args)
	}, activity.RegisterOptions{Name: launchTestActivity})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
		})
		return workflow.ExecuteActivity(ctx, launchTestActivity, launchScreenTestsArgs{
			StaggerSeconds: 5,
			Requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")},
		}).Get(ctx, nil)
	})
	var appErr *temporal.ApplicationError
	if err := env.GetWorkflowError(); !errors.As(err, &appErr) || appErr.Type() != "LaunchRetried" || !appErr.NonRetryable() {
		t.Fatalf("launch error = %v, want a non-retryable LaunchRetried", err)
	}
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2: the refusal must not be retried", attempts)
	}
	if len(h.starts) != 1 {
		t.Errorf("starts = %d, want only the first attempt's, none on the retry", len(h.starts))
	}
}

func TestLaunchScreenTestsPinsTheLoadedScriptVersion(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		StaggerSeconds: 1,
		Requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if len(results) != 2 || len(h.startArgs) != 2 {
		t.Fatalf("results = %d, starts = %d; want two of each", len(results), len(h.startArgs))
	}
	for _, started := range h.startArgs {
		if started.ScriptID == nil || *started.ScriptID != launchTestScriptID {
			t.Errorf("start %v runs script %v, want the loaded version %s", started.NodeSelection.ExplicitNodes, started.ScriptID, launchTestScriptID)
		}
	}
}

// A module built by a tenant runtime holds a capturing worker that names no
// queue, and the frontend refuses a start without one
func TestLaunchScreenTestsStartsOnTheActivityQueueWhenTheWorkerNamesNone(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	launcher := h.launcher(singleTenantWorkflowExecutor())
	launcher.taskQueue = ""
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	var activityQueue string
	env.RegisterActivityWithOptions(func(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
		activityQueue = activity.GetInfo(ctx).TaskQueue
		return launcher.run(ctx, args)
	}, activity.RegisterOptions{Name: launchTestActivity})
	if _, err := env.ExecuteActivity(launchTestActivity, launchScreenTestsArgs{
		Requests: []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a")},
	}); err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if activityQueue == "" {
		t.Fatal("the test environment ran the activity on no queue")
	}
	if len(h.starts) != 1 {
		t.Fatalf("starts = %d, want 1", len(h.starts))
	}
	if got := h.starts[0].TaskQueue; got != activityQueue {
		t.Errorf("start task queue = %q, want the launching activity's %q", got, activityQueue)
	}
}

// The serial path is the reference: the same requests at the same second must
// start under the IDs it starts, tenant prefix and clamp position included. A
// launch whose ID names no suite adds its phase after the script
func TestLaunchScreenTestsNamesStartsLikeTheSerialPath(t *testing.T) {
	t.Parallel()
	longPhase := strings.Repeat("p", MaxWorkflowIDLength)
	requests := []pipeline.LaunchScreenTestRequest{
		{
			Group: "suite", Phase: "SNST", ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{"suite-a"}, MinLaunchable: 1,
			Tags: []string{E2ETouchlessPipelineTag}, PhaseName: "smoke", WorkflowIDPipelineName: "pipeline",
		},
		{
			Group: "long-suite", Phase: "SNST", ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{"long-a"}, MinLaunchable: 1,
			Tags: []string{E2ETouchlessPipelineTag}, PhaseName: longPhase, WorkflowIDPipelineName: "pipeline",
		},
		{
			// differs from long-suite only past the clamp's cut
			Group: "long-suite-twin", Phase: "SNST", ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{"long-b"}, MinLaunchable: 1,
			Tags: []string{E2ETouchlessPipelineTag}, PhaseName: longPhase[:len(longPhase)-1] + "q", WorkflowIDPipelineName: "pipeline",
		},
		{
			Group: "plain", Phase: "SNST", ScriptName: "other.star", WorkflowName: "check", Hostnames: []string{"plain-a"}, MinLaunchable: 1,
			Tags: []string{"pipeline-test"},
		},
	}
	gate := func(hostnames []string) []string { return hostnames }
	for _, multitenant := range []bool{false, true} {
		multitenant := multitenant
		t.Run(fmt.Sprintf("multitenant_%t", multitenant), func(t *testing.T) {
			t.Parallel()
			serial := serialLaunchIDs(t, multitenant, requests, gate)

			executor := singleTenantWorkflowExecutor()
			var background context.Context
			if multitenant {
				executor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
				background = tenantcontext.WithTenantIDInContext(tenantcontext.WithTenantUUIDInContext(context.Background(), launchTestTenantUUID), launchTestTenantID)
			}
			h := newLaunchHarness(t)
			h.tick = false
			h.gate = func(_ string, hostnames []string) ([]string, error) { return gate(hostnames), nil }
			batch := slices.Clone(requests)
			// a dispatch launch is named like any suite launch, with no sequence
			batch[0].Dispatch = &pipeline.LaunchScreenTestDispatch{LaunchSequence: 7, DatacenterNodeIDs: []string{"id-suite-a"}, InvocationsKey: "smoke"}
			results, err := runLaunchActivity(t, h.launcher(executor), background, launchScreenTestsArgs{
				RunID: "11111111-1111-1111-1111-111111111111", DispatchSender: "maestro/touchless",
				DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"smoke": launchTestInvocations()},
				Requests:            batch,
			})
			if err != nil {
				t.Fatalf("launch call: %v", err)
			}
			if len(results) != len(serial) {
				t.Fatalf("results = %d, want %d", len(results), len(serial))
			}
			want := slices.Clone(serial)
			want[3] = strings.Replace(serial[3], "screen-test-other.star-", "screen-test-other.star-SNST-", 1)
			if want[3] == serial[3] {
				t.Fatalf("serial plain ID %q has no script segment to follow", serial[3])
			}
			for i, result := range results {
				if result.WorkflowID != want[i] {
					t.Errorf("request %s started as %q, want %q", requests[i].Group, result.WorkflowID, want[i])
				}
				if len(result.WorkflowID) > MaxWorkflowIDLength {
					t.Errorf("request %s ID is %d long, want at most %d", requests[i].Group, len(result.WorkflowID), MaxWorkflowIDLength)
				}
			}
			if results[1].WorkflowID == results[2].WorkflowID {
				t.Errorf("phases differing past the cut share ID %q, want distinct hash suffixes", results[1].WorkflowID)
			}
			for i, start := range h.starts {
				if !start.WorkflowExecutionErrorWhenAlreadyStarted {
					t.Errorf("start %d accepts an already-running ID", i)
				}
				if start.TaskQueue != "screen-queue" || start.Memo[MemoKeyEntrypointName] != createEntrypointName("check") {
					t.Errorf("start %d options = %+v, want the worker's task queue and the test's memo", i, start)
				}
				if multitenant && start.Memo[tenantcontext.WorkflowMemoKeyTenantUUID] != launchTestTenantUUID {
					t.Errorf("start %d memo = %v, want the activity's tenant", i, start.Memo)
				}
			}
		})
	}
}

// serialLaunchIDs launches each request through LaunchScreenTest at
// launchTestEpoch and returns the workflow IDs it started
func serialLaunchIDs(t *testing.T, multitenant bool, requests []pipeline.LaunchScreenTestRequest, gate func([]string) []string) []string {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartTime(launchTestEpoch)
	canLaunch := temporalutil.NewExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult](
		"screentest", "execute_screen_test_can_launch_fn", nil, temporalutil.DefaultFastTimeout)
	m := &Module{
		config:                       &ModuleConfig{MaxParallelTests: 3},
		tenantWorkflowExecutor:       singleTenantWorkflowExecutor(),
		Worker:                       worker.NewMockWorker(),
		executeScreenTestCanLaunchFn: canLaunch,
		wfOps: WorkflowOps{HasEntrypointFn: func(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error) {
			return true, nil
		}},
	}
	if multitenant {
		m.tenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	}
	env.RegisterActivityWithOptions(func(_ context.Context, args executeScreenTestCanLaunchFnArgs) (*executeScreenTestCanLaunchFnResult, error) {
		return &executeScreenTestCanLaunchFnResult{Hostnames: gate(args.Hostnames)}, nil
	}, activity.RegisterOptions{Name: "screentest/execute_screen_test_can_launch_fn"})
	env.RegisterWorkflowWithOptions(func(workflow.Context, ScreenTestOptions) error { return nil },
		workflow.RegisterOptions{Name: ScreenTestOrchestrationWorkflowName})
	var ids []string
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if multitenant {
			ctx = tenantcontext.WithTenantUUID(ctx, launchTestTenantUUID)
			ctx = tenantcontext.WithTenantID(ctx, launchTestTenantID)
		}
		if now := workflow.Now(ctx); !now.Equal(launchTestEpoch) {
			return fmt.Errorf("serial launches run at %v, want %v", now, launchTestEpoch)
		}
		for _, req := range requests {
			validator := newValidator(req.ScriptName, req.WorkflowName, *launchTestOptions(), canLaunch)
			_, id, _, err := m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: req.Hostnames, Tags: req.Tags, MaxParallelTests: 4, MinLaunchable: req.MinLaunchable,
					PhaseName: req.PhaseName, WorkflowIDPipelineName: req.WorkflowIDPipelineName,
				},
				Validator: validator, RunAsync: true,
			})
			if err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("serial launches: %v", err)
	}
	return ids
}

func TestLaunchScreenTestsSameSecondCollisionFailsOnlyItsRequest(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.tick = false
	other := launchTestRequest("other", "c")
	other.ScriptName = "other.star"
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		Requests: []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b"), other},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestLaunched || results[2].Kind != pipeline.LaunchScreenTestLaunched {
		t.Errorf("results = %+v, want the first start and the other test launched", results)
	}
	// a frontend's already-started answer cannot tell a collision from this
	// start's own retried request, so the collision stays unknown, naming the
	// ID it attempted but no run
	if results[1].Kind != pipeline.LaunchScreenTestUnknown || !strings.Contains(results[1].Error, "already started") ||
		results[1].WorkflowID != results[0].WorkflowID || results[1].RunID != "" {
		t.Errorf("colliding result = %+v, want it unknown at the attempted %q, not reported as the first request's run", results[1], results[0].WorkflowID)
	}
}

// Phases launch in separate calls and the stagger does not carry between
// them, so two phases' starts of one test can land in one second
func TestLaunchScreenTestsKeepsPhasesApartInOneSecond(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.tick = false
	other := launchTestRequest("b", "b")
	other.Phase = "MNST"
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		Requests: []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), other},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestLaunched || results[1].Kind != pipeline.LaunchScreenTestLaunched ||
		results[0].WorkflowID == results[1].WorkflowID {
		t.Errorf("results = %+v, want both phases launched under distinct IDs", results)
	}
}

func TestLaunchScreenTestsBuildsSerialOptions(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.gate = func(_ string, hostnames []string) ([]string, error) {
		if hostnames[0] == "node-a" {
			return hostnames[1:], nil
		}
		return hostnames, nil
	}
	dispatch := launchTestRequest("dispatch", "node-a", "node-b")
	dispatch.MinLaunchable = 1
	dispatch.MaxParallelTests = 0
	dispatch.PhaseName = "smoke"
	dispatch.Dispatch = &pipeline.LaunchScreenTestDispatch{LaunchSequence: 3, DatacenterNodeIDs: []string{"id-a", "id-b"}, InvocationsKey: "smoke-set"}
	args := launchScreenTestsArgs{
		RunID: "11111111-1111-1111-1111-111111111111", DispatchSender: "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"smoke-set": launchTestInvocations()},
		Requests:            []pipeline.LaunchScreenTestRequest{dispatch},
	}
	launcher := h.launcher(singleTenantWorkflowExecutor())
	results, err := runLaunchActivity(t, launcher, nil, args)
	if err != nil || len(results) != 1 || results[0].Kind != pipeline.LaunchScreenTestPartial {
		t.Fatalf("launch = (%+v, %v), want one partial launch", results, err)
	}
	contract, err := sharedresultstore.BuildDispatchContract(sharedresultstore.DispatchContractInput{
		RunID: args.RunID, LaunchSequence: 3, SentAt: launchTestEpoch, SuiteName: "smoke", Sender: "maestro/touchless",
		Nodes:       []sharedresultstore.DispatchNode{{Hostname: "node-b", DatacenterNodeID: "id-b"}},
		Invocations: launchTestInvocations(),
	})
	if err != nil {
		t.Fatalf("build expected contract: %v", err)
	}
	got := h.startArgs[0]
	// the one deliberate difference from the serial path: the start pins the
	// script version its options were loaded from
	scriptID := launchTestScriptID
	want := ScreenTestOptions{
		ScriptName:        "screen.star",
		EntrypointName:    createEntrypointName("check"),
		ScriptID:          &scriptID,
		NodeSelection:     &NodeSelectionConfig{ExplicitNodes: []string{"node-b"}},
		MaxParallelTests:  7,
		FixedPhaseConfigs: []FixedPhaseConfig{{PhaseName: "smoke", PhaseType: fixedPhaseTypeSingle}},
		LaunchArgs:        map[string]any{sharedresultstore.DispatchContractLaunchArg: contract, "mode": "fast"},
		Tags:              []string{"pipeline-test"},
		NodeLockMode:      NodeLockAllOrNothing,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("started options = %+v, want %+v", got, want)
	}
}

// launchTestInvocations mirrors the touchless dispatch fixture, so the
// contracts both paths build from it can be held to the same builder output
func launchTestInvocations() []sharedresultstore.DispatchInvocation {
	return []sharedresultstore.DispatchInvocation{
		{TestEntryPoint: v3.TestEntryPoint{Reference: "snst-nvssvt:smoke", TestType: "SNST"}},
		{
			TestEntryPoint: v3.TestEntryPoint{Reference: "fast-nccl:single_node", TestType: "SNST"},
			Criteria:       []v3.Criterion{{CriterionID: "busbw-floor", MetricName: "busbw", Operation: v3.OperationGE, Limit: 600.0}},
		},
	}
}

// The batch contract must be the shared builder's, byte for byte: the same
// run, sequence, sender, suite, accepted nodes and invocations, sent at the
// start's own clock read
func TestLaunchScreenTestsBuildsTheSerialDispatchContract(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.gate = func(_ string, hostnames []string) ([]string, error) { return hostnames, nil }
	request := launchTestRequest("snst", "node-b", "node-a")
	request.PhaseName = "snst"
	request.Dispatch = &pipeline.LaunchScreenTestDispatch{
		LaunchSequence: 1, DatacenterNodeIDs: []string{"registry-b", "registry-a"}, InvocationsKey: "snst",
		FrameworkConfig: json.RawMessage(`{"execution":{"parallelism":8}}`),
	}
	sentAt := time.Date(2026, time.October, 16, 12, 34, 56, 123000000, time.FixedZone("PDT", -7*60*60))
	h.clock = sentAt
	args := launchScreenTestsArgs{
		RunID: "99999999-9999-4999-8999-999999999999", DispatchSender: "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"snst": launchTestInvocations()},
		Requests:            []pipeline.LaunchScreenTestRequest{request},
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, args)
	if err != nil || len(results) != 1 || results[0].Kind != pipeline.LaunchScreenTestLaunched {
		t.Fatalf("launch = (%+v, %v), want one launch", results, err)
	}
	want, err := sharedresultstore.BuildDispatchContract(sharedresultstore.DispatchContractInput{
		RunID: args.RunID, LaunchSequence: 1, SentAt: sentAt, SuiteName: "snst", Sender: "maestro/touchless",
		Nodes: []sharedresultstore.DispatchNode{
			{Hostname: "node-b", DatacenterNodeID: "registry-b"},
			{Hostname: "node-a", DatacenterNodeID: "registry-a"},
		},
		Invocations: launchTestInvocations(), FrameworkConfig: request.Dispatch.FrameworkConfig,
	})
	if err != nil {
		t.Fatalf("build expected contract: %v", err)
	}
	got := h.startArgs[0].LaunchArgs[sharedresultstore.DispatchContractLaunchArg].(string)
	if got != want {
		t.Errorf("batch contract = %v\nwant the builder's %s", got, want)
	}

	var message v3.TestInvocationMessage
	if decodeErr := json.Unmarshal([]byte(got), &message); decodeErr != nil {
		t.Fatalf("decode contract: %v", decodeErr)
	}
	if config := string(message.TestInvocation.FrameworkConfig); config != string(request.Dispatch.FrameworkConfig) {
		t.Errorf("batch framework_config = %s, want %s", config, request.Dispatch.FrameworkConfig)
	}

	// a call that names no sender fails its dispatch requests, never the rest
	args.DispatchSender = ""
	args.Requests = []pipeline.LaunchScreenTestRequest{request, launchTestRequest("plain", "plain")}
	results, err = runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, args)
	if err != nil || len(results) != 2 || results[0].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[0].Error, "no sender") ||
		results[1].Kind != pipeline.LaunchScreenTestLaunched {
		t.Errorf("no sender = (%+v, %v), want the dispatch request failed and the plain one launched", results, err)
	}
}

// the contract names the request's framework when one is set and leaves the
// framework out when none is, as the serial path's contract does
func TestLaunchScreenTestsDispatchContractFramework(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		framework string
	}{
		{name: "set", framework: "example-framework"},
		{name: "empty"},
	} {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := newLaunchHarness(t)
			h.gate = func(_ string, hostnames []string) ([]string, error) { return hostnames, nil }
			request := launchTestRequest("snst", "node-a")
			request.PhaseName = "snst"
			request.Dispatch = &pipeline.LaunchScreenTestDispatch{
				LaunchSequence: 1, DatacenterNodeIDs: []string{"registry-a"}, InvocationsKey: "snst", FrameworkName: tt.framework,
			}
			args := launchScreenTestsArgs{
				RunID: "99999999-9999-4999-8999-999999999999", DispatchSender: "maestro/touchless",
				DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"snst": launchTestInvocations()},
				Requests:            []pipeline.LaunchScreenTestRequest{request},
			}
			results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, args)
			if err != nil || len(results) != 1 || results[0].Kind != pipeline.LaunchScreenTestLaunched {
				t.Fatalf("launch = (%+v, %v), want one launch", results, err)
			}
			var message v3.TestInvocationMessage
			if decodeErr := json.Unmarshal([]byte(h.startArgs[0].LaunchArgs[sharedresultstore.DispatchContractLaunchArg].(string)), &message); decodeErr != nil {
				t.Fatalf("decode contract: %v", decodeErr)
			}
			switch {
			case tt.framework == "" && message.Framework != nil:
				t.Errorf("framework = %+v, want none", message.Framework)
			case tt.framework != "" && (message.Framework == nil || message.Framework.Name != tt.framework):
				t.Errorf("framework = %+v, want name %s", message.Framework, tt.framework)
			}
		})
	}
}

func TestLaunchScreenTestsSlowGateFailsOnlyItsRequest(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h := newLaunchHarness(t)
	h.gateTimeout = 20 * time.Millisecond
	h.gate = func(_ string, hostnames []string) ([]string, error) {
		if hostnames[0] == "slow" {
			// bounded, so a missing deadline fails the assertion instead of hanging
			select {
			case <-release:
			case <-time.After(time.Second):
			}
		}
		return hostnames, nil
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		Requests: []pipeline.LaunchScreenTestRequest{launchTestRequest("slow", "slow"), launchTestRequest("fast", "fast")},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[0].Error, "did not answer") || results[1].Kind != pipeline.LaunchScreenTestLaunched {
		t.Errorf("results = %+v, want the slow gate's request failed and the next launched", results)
	}
}

func TestLaunchScreenTestsHungStartFailsOnlyItsRequest(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.startTimeout = 20 * time.Millisecond
	h.hangStart = map[string]bool{"hung": true}
	other := launchTestRequest("other", "other")
	other.ScriptName = "other.star"
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		StaggerSeconds: 1,
		Requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("hung", "hung"), other},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestUnknown || !strings.Contains(results[0].Error, context.DeadlineExceeded.Error()) {
		t.Errorf("hung start result = %+v, want it unknown at its own deadline, since the start may have landed", results[0])
	}
	if results[1].Kind != pipeline.LaunchScreenTestLaunched {
		t.Errorf("later result = %+v, want it launched after the hung start", results[1])
	}
}

// A stalled load must not outlast the heartbeat and fail the whole call, which
// would lose the answer of a request the call already started
func TestLaunchScreenTestsSlowLoadFailsOnlyItsTest(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.loadTimeout = 20 * time.Millisecond
	h.hangLoad = map[string]bool{"stuck.star": true}
	stuck := launchTestRequest("stuck", "stuck")
	stuck.ScriptName = "stuck.star"
	other := launchTestRequest("other", "other")
	other.ScriptName = "other.star"
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		StaggerSeconds: 1,
		Requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("first", "first"), stuck, other},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestLaunched || results[0].WorkflowID != h.startedID("first") {
		t.Errorf("first result = %+v, want the start made before the stalled load", results[0])
	}
	if results[1].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[1].Error, "did not finish") ||
		!strings.Contains(results[1].Error, context.DeadlineExceeded.Error()) {
		t.Errorf("stalled load result = %+v, want errored at the load's deadline", results[1])
	}
	if results[2].Kind != pipeline.LaunchScreenTestLaunched {
		t.Errorf("later result = %+v, want it launched after the stalled load", results[2])
	}
	if slices.Contains(h.gated, "stuck") || len(h.starts) != 2 {
		t.Errorf("gated = %v, starts = %d; want the stalled test never gated or started", h.gated, len(h.starts))
	}
}

func TestLaunchScreenTestsTruncatesALongError(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.gate = func(string, []string) ([]string, error) {
		return nil, errors.New(strings.Repeat("x", 4*maxLaunchErrorBytes))
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		Requests: []pipeline.LaunchScreenTestRequest{launchTestRequest("long", "long")},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	got := results[0].Error
	if results[0].Kind != pipeline.LaunchScreenTestErrored || len(got) != maxLaunchErrorBytes ||
		!strings.HasSuffix(got, " [truncated]") || !strings.Contains(got, "group long") {
		t.Errorf("result = %s (%d bytes), want the error cut to %d bytes and marked truncated", results[0].Kind, len(got), maxLaunchErrorBytes)
	}
}

func TestLaunchScreenTestsRefusesADispatchNamingAHostnameTwice(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	dup := launchTestRequest("dup", "node-a", "node-a")
	dup.Dispatch = &pipeline.LaunchScreenTestDispatch{LaunchSequence: 1, DatacenterNodeIDs: []string{"id-1", "id-2"}, InvocationsKey: "smoke"}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		RunID: "11111111-1111-1111-1111-111111111111", DispatchSender: "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"smoke": launchTestInvocations()},
		Requests:            []pipeline.LaunchScreenTestRequest{dup},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[0].Error, `"node-a" twice`) {
		t.Errorf("result = %+v, want the repeated hostname refused", results[0])
	}
	if len(h.gated) != 0 || len(h.starts) != 0 {
		t.Errorf("gated = %v, starts = %d; want the request refused before its gate", h.gated, len(h.starts))
	}
}

// The send time feeds no contract identity, so each start stamps its own from
// the launcher's clock rather than sharing one stamp across a staggered call
func TestLaunchScreenTestsStampsEachContractAtItsStart(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.tick = false
	request := func(group string, sequence uint64) pipeline.LaunchScreenTestRequest {
		req := launchTestRequest(group, group)
		req.PhaseName = "snst"
		req.Dispatch = &pipeline.LaunchScreenTestDispatch{LaunchSequence: sequence, DatacenterNodeIDs: []string{"id-" + group}, InvocationsKey: "snst"}
		return req
	}
	args := launchScreenTestsArgs{
		RunID: "99999999-9999-4999-8999-999999999999", StaggerSeconds: 1, DispatchSender: "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"snst": launchTestInvocations()},
		Requests:            []pipeline.LaunchScreenTestRequest{request("a", 1), request("b", 2)},
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, args)
	if err != nil || len(results) != 2 || results[0].Kind != pipeline.LaunchScreenTestLaunched || results[1].Kind != pipeline.LaunchScreenTestLaunched {
		t.Fatalf("launch = (%+v, %v), want two launches", results, err)
	}
	for i, offset := range []time.Duration{0, time.Second} {
		req := args.Requests[i]
		want, err := sharedresultstore.BuildDispatchContract(sharedresultstore.DispatchContractInput{
			RunID: args.RunID, LaunchSequence: req.Dispatch.LaunchSequence, SentAt: launchTestEpoch.Add(offset), SuiteName: "snst", Sender: "maestro/touchless",
			Nodes:       []sharedresultstore.DispatchNode{{Hostname: req.Group, DatacenterNodeID: "id-" + req.Group}},
			Invocations: launchTestInvocations(),
		})
		if err != nil {
			t.Fatalf("build expected contract: %v", err)
		}
		if got := h.startArgs[i].LaunchArgs[sharedresultstore.DispatchContractLaunchArg]; got != want {
			t.Errorf("start %d contract = %v\nwant one sent at the launcher's clock after %v: %s", i, got, offset, want)
		}
	}
}

func TestLaunchScreenTestsRefusesAStaggerBelowASecond(t *testing.T) {
	t.Parallel()
	for _, stagger := range []int{0, -1} {
		stagger := stagger
		t.Run(fmt.Sprintf("stagger_%d", stagger), func(t *testing.T) {
			t.Parallel()
			requests := []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")}
			results, calls, err := runLaunchWorkflow(t, pipeline.LaunchScreenTestsCall{StaggerSeconds: stagger, Requests: requests}, launchEveryRequest)
			if err != nil {
				t.Fatalf("launch: %v", err)
			}
			if len(calls) != 0 {
				t.Errorf("calls = %d, want none: a sub-second stagger can collide workflow IDs", len(calls))
			}
			if len(results) != len(requests) {
				t.Fatalf("results = %d, want %d", len(results), len(requests))
			}
			for i, result := range results {
				if result.Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(result.Error, "stagger") {
					t.Errorf("result %d = %+v, want errored for the stagger", i, result)
				}
			}
		})
	}
}

// can_launch may make context-aware calls; the gate deadline must reach them,
// not only stop waiting for the answer
func TestLaunchScreenTestsGateContextEndsAtItsDeadline(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.gateTimeout = 20 * time.Millisecond
	launcher := h.launcher(singleTenantWorkflowExecutor())
	gateEnded := make(chan error, 1)
	load := launcher.loadTest
	launcher.loadTest = func(ctx context.Context, scriptName, entrypointName string) (*launchableScreenTest, error) {
		test, err := load(ctx, scriptName, entrypointName)
		if err != nil {
			return nil, err
		}
		test.gate = func(ctx context.Context, _ []string) ([]string, error) {
			select {
			case <-ctx.Done():
				gateEnded <- ctx.Err()
			case <-time.After(5 * time.Second):
				gateEnded <- errors.New("gate context never ended")
			}
			return nil, ctx.Err()
		}
		return test, nil
	}
	results, err := runLaunchActivity(t, launcher, nil, launchScreenTestsArgs{
		Requests: []pipeline.LaunchScreenTestRequest{launchTestRequest("slow", "slow")},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestErrored {
		t.Errorf("result = %+v, want errored at the gate deadline", results[0])
	}
	if got := <-gateEnded; !errors.Is(got, context.DeadlineExceeded) {
		t.Errorf("gate context ended with %v, want its deadline", got)
	}
}

type launchCallRecord struct {
	args             launchScreenTestsArgs
	heartbeatTimeout time.Duration
}

func runLaunchWorkflow(t *testing.T, call pipeline.LaunchScreenTestsCall,
	answer func(args launchScreenTestsArgs) (*launchScreenTestsResult, error),
) ([]pipeline.LaunchScreenTestResult, []launchCallRecord, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := &Module{
		tenantWorkflowExecutor: singleTenantWorkflowExecutor(),
		launchScreenTestsFn: temporalutil.NewExecuteActivityFunc[launchScreenTestsArgs, launchScreenTestsResult](
			"screentest", launchScreenTestsActivityName, nil, launchScreenTestsTimeout(1, 0), launchScreenTestsRetryPolicy),
	}
	var mu sync.Mutex
	var calls []launchCallRecord
	env.RegisterActivityWithOptions(func(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
		mu.Lock()
		calls = append(calls, launchCallRecord{args: args, heartbeatTimeout: activity.GetInfo(ctx).HeartbeatTimeout})
		mu.Unlock()
		return answer(args)
	}, activity.RegisterOptions{Name: launchTestActivity})
	var results []pipeline.LaunchScreenTestResult
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		results = m.LaunchScreenTests(ctx, call)
		return nil
	})
	return results, calls, env.GetWorkflowError()
}

func launchEveryRequest(args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
	out := &launchScreenTestsResult{}
	for _, req := range args.Requests {
		out.Results = append(out.Results, pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestLaunched, WorkflowID: "wf-" + req.Group, RunID: "run"})
	}
	return out, nil
}

func TestLaunchScreenTestsSendsRequestsAsGiven(t *testing.T) {
	t.Parallel()
	dispatch := func(group, key string) pipeline.LaunchScreenTestRequest {
		return pipeline.LaunchScreenTestRequest{
			Group: group, ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{group}, MinLaunchable: 1,
			Tags: []string{E2ETouchlessPipelineTag}, PhaseName: "smoke", WorkflowIDPipelineName: "pipeline",
			Dispatch: &pipeline.LaunchScreenTestDispatch{LaunchSequence: 1, DatacenterNodeIDs: []string{"id-" + group}, InvocationsKey: key},
		}
	}
	plain := pipeline.LaunchScreenTestRequest{Group: "plain", ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{"n2"}, MinLaunchable: 1, Tags: []string{"other"}}
	call := pipeline.LaunchScreenTestsCall{
		StaggerSeconds:      1,
		DispatchSender:      "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"smoke": launchTestInvocations(), "unused": launchTestInvocations()[:1]},
		Requests:            []pipeline.LaunchScreenTestRequest{dispatch("d1", "smoke"), plain, dispatch("unknown-set", "missing"), dispatch("d2", "smoke")},
	}
	results, calls, err := runLaunchWorkflow(t, call, launchEveryRequest)
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	sent := calls[0].args
	wantSent := []pipeline.LaunchScreenTestRequest{call.Requests[0], call.Requests[1], call.Requests[3]}
	if !reflect.DeepEqual(sent.Requests, wantSent) {
		t.Errorf("sent requests = %+v, want %+v", sent.Requests, wantSent)
	}
	if len(sent.DispatchInvocations) != 1 || !reflect.DeepEqual(sent.DispatchInvocations["smoke"], launchTestInvocations()) || sent.DispatchSender != "maestro/touchless" {
		t.Errorf("sent invocations = %v, want only the set the requests name", sent.DispatchInvocations)
	}
	if sent.RunID == "" {
		t.Error("sent no run, want the workflow's run")
	}
	if len(results) != len(call.Requests) {
		t.Fatalf("results = %d, want %d", len(results), len(call.Requests))
	}
	for i, group := range map[int]string{0: "d1", 1: "plain", 3: "d2"} {
		if results[i].Kind != pipeline.LaunchScreenTestLaunched || results[i].WorkflowID != "wf-"+group {
			t.Errorf("result %d = %+v, want the call's answer for %s", i, results[i], group)
		}
	}
	if results[2].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[2].Error, `"missing"`) {
		t.Errorf("unknown invocation set result = %+v, want it refused before the call", results[2])
	}
}

func TestLaunchScreenTestsAnswersEveryRequestOfAFailedCallAsUnknown(t *testing.T) {
	t.Parallel()
	requests := []pipeline.LaunchScreenTestRequest{
		{Group: "a", ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{"a"}, MinLaunchable: 1, Tags: []string{E2ETouchlessPipelineTag}},
		{Group: "b", ScriptName: "screen.star", WorkflowName: "check", Hostnames: []string{"b"}, MinLaunchable: 1, Tags: []string{E2ETouchlessPipelineTag}},
	}
	tests := []struct {
		name    string
		answer  func(launchScreenTestsArgs) (*launchScreenTestsResult, error)
		wantErr string
	}{
		{
			name: "short result",
			answer: func(args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
				out, _ := launchEveryRequest(args)
				out.Results = out.Results[:1]
				return out, nil
			},
			wantErr: "returned 1 results; refusing a producer bug",
		},
		{
			name:    "activity failure",
			answer:  func(launchScreenTestsArgs) (*launchScreenTestsResult, error) { return nil, errors.New("worker lost") },
			wantErr: "worker lost",
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			results, calls, err := runLaunchWorkflow(t, pipeline.LaunchScreenTestsCall{StaggerSeconds: 1, Requests: requests}, tt.answer)
			if err != nil {
				t.Fatalf("launch: %v", err)
			}
			if len(calls) != 1 {
				t.Errorf("calls = %d, want one attempt: a retry could start a test twice", len(calls))
			}
			if calls[0].heartbeatTimeout != launchHeartbeatTimeout {
				t.Errorf("heartbeat timeout = %v, want %v", calls[0].heartbeatTimeout, launchHeartbeatTimeout)
			}
			if len(results) != len(requests) {
				t.Fatalf("results = %d, want %d", len(results), len(requests))
			}
			for i, result := range results {
				if result.Kind != pipeline.LaunchScreenTestUnknown || !strings.Contains(result.Error, tt.wantErr) {
					t.Errorf("result %d = %+v, want unknown with %q: the call may have started it", i, result, tt.wantErr)
				}
				// no start's attempted ID came back from a failed call
				if result.WorkflowID != "" || result.RunID != "" {
					t.Errorf("result %d execution = (%q, %q), want none", i, result.WorkflowID, result.RunID)
				}
			}
		})
	}
}

func TestChunkLaunchRequests(t *testing.T) {
	t.Parallel()
	request := func(group string, hostnames int, key string) pipeline.LaunchScreenTestRequest {
		req := launchTestRequest(group)
		for i := range hostnames {
			req.Hostnames = append(req.Hostnames, fmt.Sprintf("%s-node-%03d", group, i))
		}
		if key != "" {
			req.Dispatch = &pipeline.LaunchScreenTestDispatch{InvocationsKey: key, DatacenterNodeIDs: slices.Clone(req.Hostnames)}
		}
		return req
	}
	size := func(value any) int {
		n, err := encodedLaunchSize(value)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		return n
	}
	invocations := map[string][]sharedresultstore.DispatchInvocation{
		"big":    {{TestEntryPoint: v3.TestEntryPoint{Reference: strings.Repeat("i", 400), TestType: "SNST"}}},
		"unused": nil,
	}
	indexes := func(chunks []launchChunk) [][]int {
		var out [][]int
		for _, chunk := range chunks {
			out = append(out, chunk.indexes)
		}
		return out
	}
	unanswered := func(n int) []pipeline.LaunchScreenTestResult { return make([]pipeline.LaunchScreenTestResult, n) }

	t.Run("count", func(t *testing.T) {
		t.Parallel()
		requests := []pipeline.LaunchScreenTestRequest{request("a", 1, ""), request("b", 1, ""), request("c", 1, "")}
		results := unanswered(3)
		chunks := chunkLaunchRequests(requests, results, nil, 2, 1<<20)
		if got := indexes(chunks); !reflect.DeepEqual(got, [][]int{{0, 1}, {2}}) || !reflect.DeepEqual(results, unanswered(3)) {
			t.Errorf("chunks = %v, results = %v; want [[0 1] [2]] and none answered", got, results)
		}
	})
	t.Run("bytes", func(t *testing.T) {
		t.Parallel()
		requests := []pipeline.LaunchScreenTestRequest{request("a", 10, ""), request("b", 10, ""), request("c", 10, "")}
		budget := size(requests[0]) + size(requests[1])
		chunks := chunkLaunchRequests(requests, unanswered(3), nil, 1000, budget)
		if got := indexes(chunks); !reflect.DeepEqual(got, [][]int{{0, 1}, {2}}) {
			t.Errorf("chunks = %v, want [[0 1] [2]]", got)
		}
	})
	t.Run("an invocation set counts once per chunk", func(t *testing.T) {
		t.Parallel()
		requests := []pipeline.LaunchScreenTestRequest{request("a", 1, "big"), request("b", 1, "big"), request("c", 1, "")}
		set := size(map[string][]sharedresultstore.DispatchInvocation{"big": invocations["big"]})
		budget := size(requests[0]) + size(requests[1]) + set
		chunks := chunkLaunchRequests(requests, unanswered(3), invocations, 1000, budget)
		if got := indexes(chunks); !reflect.DeepEqual(got, [][]int{{0, 1}, {2}}) {
			t.Fatalf("chunks = %v, want [[0 1] [2]]", got)
		}
		if !reflect.DeepEqual(chunks[0].invocations, map[string][]sharedresultstore.DispatchInvocation{"big": invocations["big"]}) ||
			chunks[1].invocations != nil {
			t.Errorf("chunk invocations = %v, %v; want only the named set, where named", chunks[0].invocations, chunks[1].invocations)
		}
	})
	t.Run("an oversized request errors alone and an answered one is skipped", func(t *testing.T) {
		t.Parallel()
		requests := []pipeline.LaunchScreenTestRequest{request("a", 1, ""), request("huge", 200, ""), request("c", 1, ""), request("skipped", 1, "")}
		results := unanswered(4)
		results[3] = erroredLaunch(fmt.Errorf("answered before chunking"))
		chunks := chunkLaunchRequests(requests, results, nil, 1000, size(requests[0])*3)
		if got := indexes(chunks); !reflect.DeepEqual(got, [][]int{{0, 2}}) {
			t.Errorf("chunks = %v, want [[0 2]]", got)
		}
		if results[1].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[1].Error, "oversized") {
			t.Errorf("huge request result = %+v, want errored as oversized", results[1])
		}
		if results[0].Kind != "" || results[2].Kind != "" || results[3].Error != "answered before chunking" {
			t.Errorf("results = %+v, want only the huge request newly answered", results)
		}
	})
}

// a call's deadline must cover each request's load as well as its gate, start
// and stagger, or a slow load followed by a slow gate and start could end a
// call whose every step kept within its own budget
func TestLaunchScreenTestsTimeoutCoversEachStepOfEveryRequest(t *testing.T) {
	t.Parallel()
	stagger := 5 * time.Second
	got := launchScreenTestsTimeout(2, stagger)
	perRequest := launchStartBudget + launchGateTimeout + launchStartBudget + stagger
	if got.StartToClose != 2*perRequest {
		t.Fatalf("StartToClose = %v, want %v", got.StartToClose, 2*perRequest)
	}
	if got.ScheduleToClose != got.StartToClose+launchQueueBudget {
		t.Fatalf("ScheduleToClose = %v, want StartToClose plus the queue budget %v", got.ScheduleToClose, got.StartToClose+launchQueueBudget)
	}
}

// the cap holds on the error's JSON form: characters JSON escapes to six bytes
// must not let one error, or a chunk of them, outgrow the result
func TestLaunchScreenTestsCapsAnErrorByItsEncodedSize(t *testing.T) {
	t.Parallel()
	for _, text := range []string{strings.Repeat("<&>", 2*maxLaunchErrorBytes), strings.Repeat("é<", maxLaunchErrorBytes)} {
		got := capEncodedError(text)
		if encodedLen(got) > maxLaunchErrorBytes || !strings.HasSuffix(got, " [truncated]") || !utf8.ValidString(got) {
			t.Errorf("capEncodedError = %d encoded bytes, valid UTF-8 %v; want at most %d, marked truncated", encodedLen(got), utf8.ValidString(got), maxLaunchErrorBytes)
		}
	}
	if short := "can_launch refused <node-a>"; capEncodedError(short) != short {
		t.Errorf("capEncodedError changed an error that fits: %q", capEncodedError(short))
	}
}

// a panic in can_launch runs on the gate's own goroutine, past Temporal's
// recovery, so it must come back as that request's error and not end the worker
func TestLaunchScreenTestsGatePanicFailsOnlyItsRequest(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	h.gate = func(_ string, hostnames []string) ([]string, error) {
		if hostnames[0] == "panics" {
			panic("can_launch blew up")
		}
		return hostnames, nil
	}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		StaggerSeconds: 1,
		Requests:       []pipeline.LaunchScreenTestRequest{launchTestRequest("panics", "panics"), launchTestRequest("fine", "fine")},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[0].Error, "can_launch blew up") {
		t.Errorf("panicking gate result = %+v, want errored with the panic", results[0])
	}
	if results[1].Kind != pipeline.LaunchScreenTestLaunched {
		t.Errorf("later result = %+v, want it launched after the panicking gate", results[1])
	}
}

// a dispatch run without a suite cannot count as evidence for its phase
func TestLaunchScreenTestsRefusesADispatchWithoutAPhaseName(t *testing.T) {
	t.Parallel()
	h := newLaunchHarness(t)
	unnamed := launchTestRequest("unnamed", "node-a")
	unnamed.Dispatch = &pipeline.LaunchScreenTestDispatch{LaunchSequence: 1, DatacenterNodeIDs: []string{"id-a"}, InvocationsKey: "smoke"}
	results, err := runLaunchActivity(t, h.launcher(singleTenantWorkflowExecutor()), nil, launchScreenTestsArgs{
		RunID: "11111111-1111-1111-1111-111111111111", DispatchSender: "maestro/touchless",
		DispatchInvocations: map[string][]sharedresultstore.DispatchInvocation{"smoke": launchTestInvocations()},
		Requests:            []pipeline.LaunchScreenTestRequest{unnamed},
	})
	if err != nil {
		t.Fatalf("launch call: %v", err)
	}
	if results[0].Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(results[0].Error, "phase name") {
		t.Errorf("result = %+v, want the unnamed dispatch refused", results[0])
	}
	if len(h.gated) != 0 || len(h.starts) != 0 {
		t.Errorf("gated = %v, starts = %d; want the request refused before its gate", h.gated, len(h.starts))
	}
}

// a stagger past the bound wraps the call timeout negative, so it is refused
// before any call; the bound itself keeps a full chunk's timeout positive
func TestLaunchScreenTestsRefusesAStaggerOverTheTimeoutBound(t *testing.T) {
	t.Parallel()
	bound := launchScreenTestsTimeout(launchChunkSize, time.Duration(maxLaunchStaggerSeconds)*time.Second)
	if bound.StartToClose <= 0 || bound.ScheduleToClose <= bound.StartToClose {
		t.Errorf("timeout at the bound = %+v, want it positive and unwrapped", bound)
	}
	for _, stagger := range []int{maxLaunchStaggerSeconds + 1, math.MaxInt} {
		stagger := stagger
		t.Run(fmt.Sprintf("stagger_%d", stagger), func(t *testing.T) {
			t.Parallel()
			requests := []pipeline.LaunchScreenTestRequest{launchTestRequest("a", "a"), launchTestRequest("b", "b")}
			results, calls, err := runLaunchWorkflow(t, pipeline.LaunchScreenTestsCall{StaggerSeconds: stagger, Requests: requests}, launchEveryRequest)
			if err != nil {
				t.Fatalf("launch: %v", err)
			}
			if len(calls) != 0 {
				t.Errorf("calls = %d, want none for a stagger its timeout cannot hold", len(calls))
			}
			for i, result := range results {
				if result.Kind != pipeline.LaunchScreenTestErrored || !strings.Contains(result.Error, "stagger") {
					t.Errorf("result %d = %+v, want errored for the stagger", i, result)
				}
			}
		})
	}
}

// the gate's deadline must stop the starlark thread itself, not only the wait
// for its answer
func TestCancelWhenDoneStopsTheThread(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	thread := &starlark.Thread{}
	cancelWhenDone(ctx)(thread)
	const forever = "def gate():\n    for i in range(2147483647):\n        for j in range(2147483647):\n            pass\ngate()\n"
	_, err := starlark.ExecFileOptions(&syntax.FileOptions{}, thread, "gate.star", forever, nil)
	if err == nil || !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) {
		t.Errorf("thread ended with %v, want it cancelled at the deadline", err)
	}
}
