// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The Slurm protocol boundary: the scontrol vocabulary the wrappers speak,
// and the adapter binding the slurm module to the wrapper seams
package touchless

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Scontrol state-token vocabulary: the protocol strings the Slurm wrappers
// read and write. Protocol, not configuration — no cluster may vary these
const (
	slurmStateIdle          = "IDLE"
	slurmStateReserved      = "RESERVED"
	slurmStateMaint         = "MAINT"
	slurmStateMaintenance   = "MAINTENANCE"
	slurmStateDynamicNorm   = "DYNAMIC_NORM"
	slurmStateAllocated     = "ALLOCATED"
	slurmStateMixed         = "MIXED"
	slurmStateCompleting    = "COMPLETING"
	slurmStateDrain         = "DRAIN"
	slurmStateDraining      = "DRAINING"
	slurmStateDown          = "DOWN"
	slurmStatePlanned       = "PLANNED"
	slurmStateInvalidReg    = "INVALID_REG"
	slurmStateUnknown       = "UNKNOWN"
	slurmStateFuture        = "FUTURE"
	slurmStateFailing       = "FAILING"
	slurmStateFail          = "FAIL"
	slurmStateNotResponding = "NOT_RESPONDING"
	slurmStateResume        = "RESUME"
)

// SlurmAPI is the slice of the slurm module the Slurm wrappers perform
// against; slurmModuleAdapter satisfies it. Exported because a cluster
// simulator is a legitimate second implementor: binding a simulator here,
// below the wrappers, means simulated runs exercise the real placement
// choreography and the real classification mapper instead of re-implementing
// their judgment
type SlurmAPI interface {
	GetAllNodes(ctx workflow.Context, nodeFilters slurm.NodeFilters, freshness placementFreshness) ([]*slurm.Node, error)
	GetNodesByIDs(ctx workflow.Context, nodeIDs []string) ([]*slurm.Node, error)
	GetDomainName(hostname string) (string, error)
	GetRackName(hostname string) (string, error)
	MatchesRackNaming(hostname string) (matches bool, configured bool)
	BulkDrain(ctx workflow.Context, nodeIDs []string, reason string) error
	BulkSetSlurmState(ctx workflow.Context, nodeIDs []string, state string) (*slurm.BulkSetSlurmStateResult, error)
	RunScontrolUpdates(ctx workflow.Context, nodeIDs []string, script string, timeout time.Duration) (*command.ExecuteCommandResult, error)
	ScontrolInvocation(ctx workflow.Context) (string, error)
	GetActiveReservations(ctx workflow.Context) ([]*slurm.Reservation, error)
}

// assembleSlurm is the Slurm registry entry's assembly. The wrapper set is
// built fresh each tick from the resolved spec's bindings, so entrypoints
// sharing this engine and cfg can bind roles to different reservations
func assembleSlurm(cfg ModuleConfig, platformMod scriptrt.Module, deps PlatformDeps) (*Module, error) {
	slurmMod, ok := platformMod.(*slurm.Module)
	if !ok {
		return nil, fmt.Errorf("platform %s needs a *slurm.Module, got %T", PlatformSlurm, platformMod)
	}
	return assembleSlurmWrappedPipeline(cfg, slurmModuleAdapter{slurm: slurmMod}, deps.ScreenTest,
		deps.Registry, newCounterMetrics(deps.Metrics), deps.History, deps.ResolveBCM)
}

// assembleSlurmWrappedPipeline is the one assembly every SlurmAPI-backed
// module goes through, so a second implementor (a simulator) cannot drift
// from the production wrapper set
func assembleSlurmWrappedPipeline(cfg ModuleConfig, api SlurmAPI, screentestMod screentestModule,
	registryMod noderegistryModule, metrics MetricsCapability, historyMod historyModule, resolveBCM func(pipelineBindings) (BCMCapability, error),
) (*Module, error) {
	if cfg.Platform != PlatformSlurm {
		return nil, fmt.Errorf("config selects platform %q; this assembly wires the %s wrapper set", cfg.Platform, PlatformSlurm)
	}
	return &Module{platform: PlatformSlurm, build: func(spec *pipelineSpec, scope pipeline.ResolvedScope) (Deps, error) {
		bindings := spec.bindings
		bcmHealth, err := resolveBCM(bindings)
		if err != nil {
			return Deps{}, err
		}
		slurmBound, ok := bindings.platform.(slurmBindings)
		if !ok {
			return Deps{}, fmt.Errorf("slurm assembly needs slurm bindings, got %T; refusing a producer bug", bindings.platform)
		}
		classifier := newSlurmClassifier(api)
		eligibility := newPipelineEligibility(screentestMod, scope)
		return Deps{
			Placement:      newSlurmPlacement(api, eligibility, bindings, slurmBound),
			Eligibility:    eligibility,
			Classifier:     classifier,
			Registry:       newRegistryLookup(registryMod),
			ScreenTest:     newScreentestLauncher(screentestMod, bindings),
			Recorder:       newPipelineRecorder(screentestMod, bindings),
			Notifier:       newPipelineNotifier(screentestMod, bindings),
			Metrics:        metrics,
			Evidence:       newPipelineEvidence(screentestMod, historyMod, classifier.locate),
			Locks:          newScreentestLocks(screentestMod),
			BCM:            bcmHealth,
			Fitness:        newSharedStoreFitness(screentestMod),
			OperatorInputs: newPipelineOperatorInputs(screentestMod),
			Printer:        activityPrinter{},
			Clock:          workflowClock{},
		}, nil
	}}, nil
}

// the slurm module's bool tail args, named so each call site states which
// semantics it picked rather than shipping a bare literal
const (
	// resyncSlurmCache re-reads scontrol before answering: population reads
	// take it so decisions judge the cluster as-now; follow-up reads keyed by
	// IDs from such a read reuse the already-synced cache
	resyncSlurmCache = true
	// noWaitForState returns once scontrol accepts the mutation: per-node
	// verdicts arrive in results and reads resync the cache, so waiting buys nothing
	noWaitForState = false
)

func resyncFor(freshness placementFreshness) bool {
	if freshness != placementRecent {
		return resyncSlurmCache
	}
	return !resyncSlurmCache
}

// slurmModuleAdapter binds the slurm module to SlurmAPI
type slurmModuleAdapter struct {
	slurm *slurm.Module
}

var _ SlurmAPI = slurmModuleAdapter{}

func (a slurmModuleAdapter) GetAllNodes(ctx workflow.Context, nodeFilters slurm.NodeFilters, freshness placementFreshness) ([]*slurm.Node, error) {
	// the table refreshes every sync_interval, so a recent view is at most that
	// old; waiting for a new sync only pays after the tick changed the world
	return a.readNodes(ctx, nodeFilters, resyncFor(freshness))
}

func (a slurmModuleAdapter) GetNodesByIDs(ctx workflow.Context, nodeIDs []string) ([]*slurm.Node, error) {
	// the IDs come from a population read that already synced
	return a.readNodes(ctx, slurm.NodeFilters{ExactNodeIDsFilter: nodeIDs}, !resyncSlurmCache)
}

// readNodes reads only the fields the wrappers judge; the other Node fields
// stay zero
func (a slurmModuleAdapter) readNodes(ctx workflow.Context, nodeFilters slurm.NodeFilters, waitForSync bool) ([]*slurm.Node, error) {
	summaries, err := a.slurm.GetAllNodeSummariesPaged(ctx, nodeFilters, waitForSync, slurmReadPageSize)
	if err != nil {
		return nil, err
	}
	nodes := make([]*slurm.Node, len(summaries))
	for i, summary := range summaries {
		nodes[i] = summary.AsNode()
	}
	return nodes, nil
}

func (a slurmModuleAdapter) GetDomainName(hostname string) (string, error) {
	// context.Background() is safe only because slurm's answer is pure
	// pattern-matching; this runs in workflow code, so it must stay I/O-free.
	return a.slurm.GetDomainName(context.Background(), hostname)
}

func (a slurmModuleAdapter) GetRackName(hostname string) (string, error) {
	return a.slurm.GetRackName(hostname)
}

func (a slurmModuleAdapter) MatchesRackNaming(hostname string) (bool, bool) {
	return a.slurm.MatchesRackNaming(hostname)
}

func (a slurmModuleAdapter) BulkDrain(ctx workflow.Context, nodeIDs []string, reason string) error {
	return a.slurm.BulkDrain(ctx, nodeIDs, reason, noWaitForState)
}

func (a slurmModuleAdapter) BulkSetSlurmState(ctx workflow.Context, nodeIDs []string, state string) (*slurm.BulkSetSlurmStateResult, error) {
	return a.slurm.BulkSetSlurmState(ctx, nodeIDs, state, noWaitForState)
}

func (a slurmModuleAdapter) RunScontrolUpdates(ctx workflow.Context, nodeIDs []string, script string, timeout time.Duration) (*command.ExecuteCommandResult, error) {
	return a.slurm.RunScontrolUpdates(ctx, nodeIDs, script, timeout)
}

func (a slurmModuleAdapter) ScontrolInvocation(ctx workflow.Context) (string, error) {
	return a.slurm.ScontrolInvocation(ctx)
}

func (a slurmModuleAdapter) GetActiveReservations(ctx workflow.Context) ([]*slurm.Reservation, error) {
	return a.slurm.GetActiveReservations(ctx)
}
