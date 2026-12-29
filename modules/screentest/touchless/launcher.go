// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The launcher wrapper: dispatches one planned test through the screentest
// module's orchestration. Platform-neutral — which scheduler runs underneath
// a test is the screentest module's concern, never this seam's
package touchless

import (
	"errors"
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

// touchlessEngineIdentity attributes the engine's own resets
const touchlessEngineIdentity = "touchless-engine"

// screentestLauncher implements ScreenTestCapability over the screentest module
type screentestLauncher struct {
	screentest screentestModule
	// maxParallel is passed explicitly: the screentest module's unset-config
	// default is sized for interactive use and would silently throttle the pipeline
	maxParallel int
	// resolved holds this tick's tests; the launcher is built per tick, so a
	// replay rebuilds it from the same recorded lookups
	resolved map[testIdentity]ResolvedScreenTest
	// Batches and phases share this tick's launcher, so repeated dispatches
	// cannot reuse identities by restarting a batch-local sequence.
	dispatchLaunchSequence uint64
}

type testIdentity struct {
	scriptName, workflowName string
}

var _ ScreenTestCapability = (*screentestLauncher)(nil)

func newScreentestLauncher(module screentestModule, bindings pipelineBindings) *screentestLauncher {
	return &screentestLauncher{screentest: module, maxParallel: bindings.maxParallelTests, resolved: map[testIdentity]ResolvedScreenTest{}}
}

// ResolveTest looks each test up once per tick; a test two phases share
// resolves at the first
func (l *screentestLauncher) ResolveTest(ctx workflow.Context, phase pipeline.PhaseType, test suite) error {
	identity := testIdentity{scriptName: test.ScriptName, workflowName: test.WorkflowName}
	resolved, done := l.resolved[identity]
	if !done {
		var err error
		resolved, err = l.screentest.ResolveScreenTest(ctx, test.ScriptName, test.WorkflowName)
		if err != nil {
			return fmt.Errorf("phase %s test %s/%s: %w", phase, test.ScriptName, test.WorkflowName, err)
		}
	}
	if err := validateDispatchContractBinding(phase, test, resolved); err != nil {
		return err
	}
	if !done {
		l.resolved[identity] = resolved
	}
	return nil
}

// validateDispatchContractBinding keeps the suite and validator declarations
// paired. Otherwise a deterministic configuration error would surface only
// after can_launch and repeat on every tick.
func validateDispatchContractBinding(phase pipeline.PhaseType, test suite, resolved ResolvedScreenTest) error {
	hasInvocations := len(test.Invocations) > 0
	declaresContract := resolved.DeclaresLaunchArg(sharedresultstore.DispatchContractLaunchArg)
	if hasInvocations == declaresContract {
		return nil
	}
	if hasInvocations {
		return fmt.Errorf(
			"phase %s test %s/%s declares invocations, but its validator does not declare launch argument %q",
			phase, test.ScriptName, test.WorkflowName, sharedresultstore.DispatchContractLaunchArg,
		)
	}
	return fmt.Errorf(
		"phase %s test %s/%s uses a validator that declares launch argument %q, but its suite entry declares no invocations",
		phase, test.ScriptName, test.WorkflowName, sharedresultstore.DispatchContractLaunchArg,
	)
}

// RegisterPipeline relays to the screentest module's pipeline registry
func (l *screentestLauncher) RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error {
	return l.screentest.RegisterPipeline(ctx, args)
}

// GetOrCreatePipelineRun relays to the screentest module's own upsert
func (l *screentestLauncher) GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.ResolvedScope) (int64, error) {
	return l.screentest.GetOrCreatePipelineRun(ctx, scope.Scope())
}

// refusedOutcome names the requested nodes the gate left out of accepted
func refusedOutcome(hostnames, accepted []string) LaunchOutcome {
	acceptedSet := make(map[string]bool, len(accepted))
	for _, hostname := range accepted {
		acceptedSet[hostname] = true
	}
	blocked := make([]string, 0)
	for _, hostname := range hostnames {
		if !acceptedSet[hostname] {
			blocked = append(blocked, hostname)
		}
	}
	// the gate is the test's own registered can_launch — this wrapper
	// cannot know its semantics, so it claims no reason code; the text
	// names the blocked nodes and a code-aware layer can say more later
	return LaunchOutcome{
		IsRefused: true,
		Blocked:   blocked,
		Reason: fmt.Sprintf("%d of %d nodes are not launchable (%s)",
			len(blocked), len(hostnames), strings.Join(blocked, ",")),
	}
}

// LaunchAll sends the launches as one batch call. A request this wrapper
// refuses is answered with its error and never sent. Every run's workflow ID
// names the pipeline, so two pipelines launching one test stay apart
func (l *screentestLauncher) LaunchAll(ctx workflow.Context, scope pipeline.ResolvedScope, reqs []LaunchRequest, staggerSeconds int) []LaunchAnswer {
	answers := make([]LaunchAnswer, len(reqs))
	// a replay must see the parallelism the original run dispatched with, not the worker's current config
	var maxParallel int
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return l.maxParallel
	}).Get(&maxParallel); err != nil {
		for i := range answers {
			answers[i].Err = fmt.Errorf("read launch parallelism: %w", err)
		}
		return answers
	}
	call := pipeline.LaunchScreenTestsCall{StaggerSeconds: staggerSeconds, DispatchSender: dispatchSenderTouchless}
	var sent []int
	for i, req := range reqs {
		if err := validateLaunchRequest(req); err != nil {
			answers[i].Err = err
			continue
		}
		if _, ok := l.resolved[testIdentity{scriptName: req.TestScriptName, workflowName: req.TestWorkflowName}]; !ok {
			answers[i].Err = fmt.Errorf("launch of %s/%s for phase %s was never resolved this tick; refusing a producer bug", req.TestScriptName, req.TestWorkflowName, req.Phase)
			continue
		}
		request := pipeline.LaunchScreenTestRequest{
			Group: req.Group, Phase: req.Phase,
			ScriptName: req.TestScriptName, WorkflowName: req.TestWorkflowName,
			Hostnames: hostnamesOf(req.Nodes), MinLaunchable: req.MinLaunchable,
			Tags: l.runTags(scope, req), MaxParallelTests: maxParallel,
			WorkflowIDPipelineName: scope.RunSelectionTag(), PhaseName: recordedPhaseName(req.Phase, req.suite()),
		}
		if len(req.Invocations) > 0 {
			l.dispatchLaunchSequence++
			request.Dispatch = &pipeline.LaunchScreenTestDispatch{
				LaunchSequence:    l.dispatchLaunchSequence,
				DatacenterNodeIDs: idsOf(req.Nodes),
				InvocationsKey:    string(req.Phase),
				FrameworkConfig:   req.FrameworkConfig,
				FrameworkName:     req.FrameworkName,
			}
			if call.DispatchInvocations == nil {
				call.DispatchInvocations = map[string][]sharedresultstore.DispatchInvocation{}
			}
			call.DispatchInvocations[string(req.Phase)] = dispatchInvocations(req.Invocations)
		}
		call.Requests = append(call.Requests, request)
		sent = append(sent, i)
	}
	if len(sent) == 0 {
		return answers
	}
	results := l.screentest.LaunchScreenTests(ctx, call)
	for k, i := range sent {
		if len(results) != len(sent) {
			answers[i].Outcome = unknownOutcome(hostnamesOf(reqs[i].Nodes), fmt.Sprintf("launch call answered %d results for %d requests", len(results), len(sent)))
			continue
		}
		answers[i] = launchAnswerOf(call.Requests[k].Hostnames, results[k])
	}
	return answers
}

// launchAnswerOf reads one batch result. Accepted is left out when the gate
// took every node, and a kind this engine does not know may have started
func launchAnswerOf(hostnames []string, result pipeline.LaunchScreenTestResult) LaunchAnswer {
	switch result.Kind {
	case pipeline.LaunchScreenTestLaunched, pipeline.LaunchScreenTestPartial:
		launched := hostnames
		if result.Accepted != nil {
			launched = result.Accepted
		}
		return LaunchAnswer{Outcome: LaunchOutcome{WorkflowID: result.WorkflowID, Launched: launched}}
	case pipeline.LaunchScreenTestRefused:
		return LaunchAnswer{Outcome: refusedOutcome(hostnames, result.Accepted)}
	case pipeline.LaunchScreenTestErrored:
		return LaunchAnswer{Err: errors.New(result.Error)}
	case pipeline.LaunchScreenTestUnknown:
		return LaunchAnswer{Outcome: unknownOutcome(hostnames, result.Error)}
	default:
		return LaunchAnswer{Outcome: unknownOutcome(hostnames, fmt.Sprintf("launch answered unrecognized result kind %q", result.Kind))}
	}
}

// validateLaunchRequest catches the producer bugs a real dispatch must never
// reach: an empty cohort, an unnamed test, or a request nobody assigned to a
// phase
func validateLaunchRequest(req LaunchRequest) error {
	if len(req.Nodes) == 0 {
		return fmt.Errorf("launch of %s/%s names no nodes; refusing a producer bug", req.TestScriptName, req.TestWorkflowName)
	}
	if req.TestScriptName == "" || req.TestWorkflowName == "" {
		return fmt.Errorf("launch for phase %s does not name the test to dispatch; refusing a producer bug", req.Phase)
	}
	if req.Phase == "" {
		return fmt.Errorf("launch of %s/%s belongs to no phase; refusing a producer bug", req.TestScriptName, req.TestWorkflowName)
	}
	return nil
}

// ResetPhaseTest stamps the attribution and clock a planner may not read
func (l *screentestLauncher) ResetPhaseTest(ctx workflow.Context, scope pipeline.ResolvedScope, req ResetPhaseTestRequest) error {
	hostnames := make(map[string]string, len(req.Nodes))
	for _, node := range req.Nodes {
		hostnames[node.DatacenterNodeID] = node.Hostname
	}
	return l.screentest.ResetPipelineTests(ctx, pipeline.ResetPipelineTestsArgs{
		Scope: scope.Scope(),
		Phase: req.Phase,
		Tests: []pipeline.Validator{{
			ScriptName: req.Test.ScriptName, WorkflowName: req.Test.WorkflowName, PhaseName: recordedPhaseName(req.Phase, req.Test),
		}},
		DomainName:              req.DomainName,
		RackName:                req.RackName,
		DatacenterNodeIDs:       idsOf(req.Nodes),
		DatacenterNodeHostnames: hostnames,
		ResetAt:                 workflow.Now(ctx),
		CreatedBy:               touchlessEngineIdentity,
	})
}

// runTags joins the pipeline's identity tag with the plan-stated ones.
// The join happens here, not in the planner: plans must be portable across
// pipelines, so only this wrapper stamps whose launch it is
func (l *screentestLauncher) runTags(scope pipeline.ResolvedScope, req LaunchRequest) []string {
	return append([]string{scope.RunSelectionTag()}, req.RunTags...)
}
