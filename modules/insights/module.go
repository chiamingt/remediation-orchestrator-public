// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/hostinventory"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	ModuleName = "insights"

	// Workflow
	RecordHostDeterminationScheduleID   = "schedule_record_host_determination"
	RecordHostDeterminationWorkflowName = "record_host_determination"
	BreakFixEffectivenessWorkflowName   = "record_breakfix_effectiveness"
	BreakFixEffectivenessScheduleID     = "schedule_record_breakfix_effectiveness"
	NodeRoutedWorkflowName              = "record_node_routed"
	NodeRoutedScheduleID                = "schedule_record_node_routed"
)

// Module produces insights for the hosts in the cluster.
type Module struct {
	logger           *slog.Logger
	fn               activityFuncs
	pool             *pgxpool.Pool
	slurmModule      *slurm.Module
	hostSummaries    hostinventory.Provider
	historyModule    *history.Module
	metricsModule    *metrics.Module
	recidivismModule *recidivism.Module
	cfg              *ModuleConfig
	urs              Ruleset

	// Ticket URL configuration for generating hyperlinks
	ticketPrefixURLMap map[string]history.TicketSettings
}

// NewModule creates a new insights module.
func NewModule(mc *ModuleConfig, pool *pgxpool.Pool, slurmModule *slurm.Module, hostSummaries hostinventory.Provider, historyModule *history.Module, metricsModule *metrics.Module, recidivismModule *recidivism.Module, temporalWorker worker.Worker, logger *slog.Logger) (*Module, error) {
	mc.InitDefaults()
	err := mc.Validate()
	if err != nil {
		return nil, fmt.Errorf("invalid config in insights module: %w", err)
	}
	urs, err := ParseRuleset(mc.UnattendanceRules)
	if err != nil {
		return nil, err
	}

	mod := &Module{
		logger:             logger,
		pool:               pool,
		slurmModule:        slurmModule,
		hostSummaries:      hostSummaries,
		historyModule:      historyModule,
		metricsModule:      metricsModule,
		recidivismModule:   recidivismModule,
		cfg:                mc,
		urs:                urs,
		ticketPrefixURLMap: getTicketPrefixURLMap(mc),
	}
	mod.registerActivities(temporalWorker)

	mod.defineMetrics()

	// Register workflows (schedules are created by the moduleloader via ScheduleSpecs)
	temporalWorker.RegisterWorkflow(RecordHostDeterminationWorkflowName, mod.produceInsightsWF)
	temporalWorker.RegisterWorkflow(BreakFixEffectivenessWorkflowName, mod.recordBreakFixEffectivenessWF)
	temporalWorker.RegisterWorkflow(NodeRoutedWorkflowName, mod.recordNodeRoutedWF)

	return mod, nil
}

// Doc describes the module.
func (mod *Module) Doc() string {
	return "The insights module runs on a schedule to produce insights from the Slurm and History data."
}

func (mod *Module) ToStarDict(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_allowed_tags": scriptrt.MakeStarFn(
			"Get the list of allowed Slurm drain reason tags for break/fix automation. Returns an empty list if no configuration exists.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "tags", Doc: "List of allowed tags, or empty list if not configured."},
			},
			func(t *starlark.Thread) ([]string, error) {
				if mod.cfg == nil {
					return []string{}, nil
				}
				return mod.cfg.AllowedSlurmReasonTags, nil
			},
		),
	}
}

// HostDetermination calculates host determination for all hosts visible in the data center.
func (mod *Module) HostDetermination(ctx context.Context) ([]*HostDetermination, error) {
	determinations, _, err := mod.collectHostDeterminations(ctx)
	return determinations, err
}

func (mod *Module) collectHostDeterminations(ctx context.Context) ([]*HostDetermination, []*slurm.Node, error) {
	brokenNodes, err := mod.historyModule.BrokenNodes(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get broken node history: %w", err)
	}
	return mod.hostDeterminationFrom(ctx, brokenNodes)
}

// hostDeterminationFrom computes host determination using pre-fetched broken
// node history, avoiding a redundant BrokenNodes query when the caller already
// holds the result.
func (mod *Module) hostDeterminationFrom(ctx context.Context, brokenNodes map[int][]*history.NodeHistory) ([]*HostDetermination, []*slurm.Node, error) {
	var err error
	var slurmNodeData []*slurm.Node
	if mod.slurmModule != nil {
		slurmNodeData, err = mod.getSlurmNodeData(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get Slurm node data: %w", err)
		}
	}
	var hostSummaries []hostinventory.HostSummary
	if mod.hostSummaries != nil {
		hostSummaries, err = mod.hostSummaries.HostSummaries(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get host summaries: %w", err)
		}
	}
	return mod.determineAllHosts(ctx, slurmNodeData, hostSummaries, brokenNodes), slurmNodeData, nil
}

// IrregularHosts identifies all hosts in the data center with irregularities.
func (mod *Module) IrregularHosts(ctx context.Context) (irregularities []*IrregularHost, err error) {
	irregularities, _, err = mod.collectIrregularHosts(ctx)
	if err != nil {
		return nil, err
	}
	return mod.filterIrregularHosts(irregularities), nil
}

func (mod *Module) collectIrregularHosts(ctx context.Context) ([]*IrregularHost, []*slurm.Node, error) {
	slurmNodeData, err := mod.getSlurmNodeData(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get Slurm node data: %w", err)
	}
	recentBreakfixes, err := mod.historyModule.RecentBreakfixes(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get broken node history: %w", err)
	}
	var drainedNodes map[string]bool
	if mod.slurmModule != nil {
		nodes, err := mod.slurmModule.GetDrainedNodesCtx(ctx)
		if err != nil {
			mod.logger.Error("Failed to get drained nodes for irregularity check, falling back to isDown", "error", err)
		} else {
			drainedNodes = make(map[string]bool, len(nodes))
			for _, n := range nodes {
				drainedNodes[n.ClusterID+" "+n.NodeID] = true
			}
		}
	}
	irregularities := mod.checkAllHostsForIrregularities(ctx, slurmNodeData, recentBreakfixes, drainedNodes)
	return irregularities, slurmNodeData, nil
}

func (mod *Module) RecidivousHosts(ctx context.Context) (recidivists []*RecidivousHost, err error) {
	if mod.recidivismModule == nil {
		mod.logger.Warn("recidivism module not available for insights module. skipping recidivism calculation")
		return []*RecidivousHost{}, nil
	}

	recidivistsMap, err := mod.recidivismModule.GetRecidivists(ctx, time.Now())
	if err != nil {
		mod.logger.Error("failed to get recidivists", "error", err)
		return nil, fmt.Errorf("failed to get recidivists: %w", err)
	}

	for hostname, recidivist := range recidivistsMap {
		failureHistory := make([]RecidivousFailureDetail, 0, len(recidivist.FailureHistory))
		for _, failure := range recidivist.FailureHistory {
			failureHistory = append(failureHistory, RecidivousFailureDetail{
				Timestamp:   failure.Timestamp,
				TriageClass: failure.TriageClass,
				DrainReason: failure.DrainReason,
			})
		}
		recidivists = append(recidivists, &RecidivousHost{
			ClusterID:               recidivist.ClusterID,
			Hostname:                hostname,
			RecidivistIDField:       recidivist.RecidivistIDField,
			RecidivistID:            recidivist.RecidivistID,
			TimeWindowHours:         int(recidivist.TimeWindowDuration.Hours()),
			FailureHistory:          failureHistory,
			RepeatClass:             recidivist.RepeatClass,
			RepeatCountThreshold:    recidivist.RepeatCountThreshold,
			SameClassCountThreshold: recidivist.SameClassCountThreshold,
		})
	}

	return recidivists, nil
}

func (mod *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	syncInterval := time.Duration(mod.cfg.IntervalSecs) * time.Second
	specs := []client.ScheduleOptions{
		{
			ID: RecordHostDeterminationScheduleID,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: syncInterval}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:        RecordHostDeterminationScheduleID,
				Workflow:  RecordHostDeterminationWorkflowName,
				TaskQueue: taskQueue,
			},
		},
		{
			ID: BreakFixEffectivenessScheduleID,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: syncInterval}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:        BreakFixEffectivenessScheduleID,
				Workflow:  BreakFixEffectivenessWorkflowName,
				TaskQueue: taskQueue,
			},
		},
	}
	if mod.cfg.NodeRoutedConfig.ScheduleIntervalMinutes > 0 {
		specs = append(specs, client.ScheduleOptions{
			ID: NodeRoutedScheduleID,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: time.Duration(mod.cfg.NodeRoutedConfig.ScheduleIntervalMinutes) * time.Minute}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:        NodeRoutedScheduleID,
				Workflow:  NodeRoutedWorkflowName,
				TaskQueue: taskQueue,
			},
		})
	}
	return specs
}

// produceInsightsWF determines the status of each host and pushes the appropriate metrics to the OpenTelemetry collector.
func (mod *Module) produceInsightsWF(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	version := workflow.GetVersion(ctx, "slumless_host_determination", workflow.DefaultVersion, 1)
	if version == 1 {
		// Produce host determination metrics
		_, err := mod.fn.hostDetermination(ctx, hostDeterminationInputArgs{}).Get(ctx)
		if err != nil {
			logger.Error("failed to meter host determination",
				"err", err,
			)
		}
		if mod.slurmModule == nil {
			// for slurmless clusters, stop here as we are not ready to produce any other metrics
			return nil
		}
		// Record raw Slurm metrics
		_, err = mod.fn.meterRawSlurm(ctx, meterRawSlurmInputArgs{}).Get(ctx)
		if err != nil {
			logger.Error("failed to record raw Slurm metrics",
				"err", err,
			)
		}
	} else {
		// Record raw Slurm metrics
		_, err := mod.fn.meterRawSlurm(ctx, meterRawSlurmInputArgs{}).Get(ctx)
		if err != nil {
			logger.Error("failed to record raw Slurm metrics",
				"err", err,
			)
		}
		// Produce host determination metrics
		_, err = mod.fn.hostDetermination(ctx, hostDeterminationInputArgs{}).Get(ctx)
		if err != nil {
			logger.Error("failed to meter host determination",
				"err", err,
			)
		}
	}
	// Produce irregular hosts metrics
	_, err := mod.fn.irregularHosts(ctx, irregularHostsInputArgs{}).Get(ctx)
	if err != nil {
		logger.Error("failed to meter irregular hosts",
			"err", err,
		)
	}
	// Produce recidivious host metrics
	_, err = mod.fn.recidivism(ctx, recidivismInputArgs{
		Now: workflow.Now(ctx),
	}).Get(ctx)
	if err != nil {
		logger.Error("failed to meter recidivism",
			"err", err,
		)
	}
	// Produce Slurm NVL domains metrics (DB-based)
	_, err = mod.fn.countNVLDomains(ctx, countNVLDomainsInputArgs{}).Get(ctx)
	if err != nil {
		logger.Error("failed to meter Slurm NVL domains",
			"err", err,
		)
	}

	return nil
}

func (mod *Module) getSlurmNodeData(ctx context.Context) ([]*slurm.Node, error) {
	if mod.slurmModule == nil {
		mod.logger.Warn("slurm module not available for insights module. skipping raw Slurm metrics")
		return []*slurm.Node{}, nil
	}
	// Get info from the Slurm module for all nodes (may include hosts from multiple clusters)
	allNodes := []*slurm.Node{}
	const pageSize = 16 << 10
	total := pageSize
	for cursor := 0; cursor < total; cursor += pageSize {
		page := cursor/pageSize + 1 // Page is 1-based
		nodes, slurmErr := mod.slurmModule.GetNodesCtx(ctx, slurm.PaginationArgs{
			Page:     page,
			PageSize: pageSize,
		}, slurm.NodeFilters{})
		if slurmErr != nil {
			mod.logger.Error("failed to get nodes from slurm",
				"err", slurmErr,
				"cursor", cursor,
				"page", page)
			return nil, fmt.Errorf("failed to get nodes from slurm: %w", slurmErr)
		}
		total = nodes.Total
		allNodes = append(allNodes, nodes.Nodes...)
	}
	return allNodes, nil
}

// recordBreakFixEffectivenessResult is the result of the recordBreakFixEffectivenessWF workflow.
type recordBreakFixEffectivenessResult struct {
	RecordsRecorded int
	Next            time.Time
}

// recordBreakFixEffectivenessWF is the workflow for recording the breakfix effectiveness metrics.
func (mod *Module) recordBreakFixEffectivenessWF(ctx workflow.Context) (*recordBreakFixEffectivenessResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 10 * time.Minute})
	logger := workflow.GetLogger(ctx)

	now := workflow.Now(ctx)
	from := now.Add(-1 * time.Duration(mod.cfg.IntervalSecs) * time.Second)

	if workflow.HasLastCompletionResult(ctx) {
		var lastResultData recordBreakFixEffectivenessResult
		if err := workflow.GetLastCompletionResult(ctx, &lastResultData); err == nil {
			from = lastResultData.Next
		}
	} else {
		logger.Info("breakfix effectiveness has no previous records, using default start time")
	}
	logger.Info("starting breakfix effectiveness calculation", "startTime", from, "endTime", now)

	result, err := mod.fn.breakFixEffectiveness(ctx, breakFixEffectivenessInputArgs{From: from, To: now}).Get(ctx)
	if err != nil {
		logger.Error("failed to calculate breakfix effectiveness", "error", err)
		return &recordBreakFixEffectivenessResult{Next: from}, err
	}
	logger.Info("breakfix effectiveness completed", "nextStartTime", result.Next, "records", len(result.Records))

	return &recordBreakFixEffectivenessResult{
		RecordsRecorded: len(result.Records),
		Next:            result.Next,
	}, nil
}

type recordNodeRoutedResult struct {
	RecordsRecorded int
	From            time.Time
	To              time.Time
}

// recordNodeRoutedWF is the workflow for recording the node routed metrics.
func (mod *Module) recordNodeRoutedWF(ctx workflow.Context) (*recordNodeRoutedResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 10 * time.Minute})
	logger := workflow.GetLogger(ctx)

	now := workflow.Now(ctx)
	from := now.Add(-1 * time.Duration(mod.cfg.NodeRoutedConfig.QueryWindowHours) * time.Hour)
	var lastReportedAt time.Time
	if workflow.HasLastCompletionResult(ctx) {
		var lastWFResultData recordNodeRoutedResult
		if err := workflow.GetLastCompletionResult(ctx, &lastWFResultData); err == nil {
			lastReportedAt = lastWFResultData.To
		}
		// query events from (the last reported time - timeout window) if this time is eariler than the normal query window (now - query window hours)
		// this is to recover from the data loss if the previous workflow failed.
		adjustedQueryWindowFrom := lastReportedAt.Add(-1 * time.Duration(mod.cfg.NodeRoutedConfig.TimeoutHours) * time.Hour)
		if adjustedQueryWindowFrom.Before(from) {
			from = adjustedQueryWindowFrom
		}
	} else {
		lastReportedAt = from
	}
	logger.Info("starting node routed calculation", "startTime", from, "endTime", now, "lastReportedAt", lastReportedAt)

	result, err := mod.fn.nodeRouted(ctx, nodeRoutedInputArgs{From: from, To: now, LastReportedAt: lastReportedAt}).Get(ctx)
	if err != nil {
		logger.Error("failed to calculate node routed", "error", err)
		return &recordNodeRoutedResult{From: from, To: now}, err
	}
	logger.Info("node routed calcuation completed", "records", len(result.Summary.RoutedRecords))

	return &recordNodeRoutedResult{
		RecordsRecorded: len(result.Summary.RoutedRecords),
		From:            from,
		To:              now,
	}, nil
}
