// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type activityFuncs struct {
	hostDetermination     temporalutil.ExecuteActivityFunc[hostDeterminationInputArgs, hostDeterminationOutputArgs]
	recidivism            temporalutil.ExecuteActivityFunc[recidivismInputArgs, recidivismOutputArgs]
	breakFixEffectiveness temporalutil.ExecuteActivityFunc[breakFixEffectivenessInputArgs, breakFixEffectivenessOutputArgs]
	meterRawSlurm         temporalutil.ExecuteActivityFunc[meterRawSlurmInputArgs, meterRawSlurmOutputArgs]
	irregularHosts        temporalutil.ExecuteActivityFunc[irregularHostsInputArgs, irregularHostsOutputArgs]
	isRecidivist          temporalutil.ExecuteActivityFunc[isRecidivistInputArgs, isRecidivistOutputArgs]
	nodeRouted            temporalutil.ExecuteActivityFunc[nodeRoutedInputArgs, nodeRoutedOutputArgs]
	countNVLDomains       temporalutil.ExecuteActivityFunc[countNVLDomainsInputArgs, countNVLDomainsOutputArgs]
}

func (mod *Module) registerActivities(temporalWorker worker.Worker) {
	timeout := temporalutil.Timeout{
		StartToClose:    temporalutil.DefaultFastTimeout.StartToClose,
		ScheduleToClose: time.Duration(mod.cfg.IntervalSecs) * time.Second,
	}
	mod.fn.hostDetermination = temporalutil.RegisterActivity(temporalWorker, ModuleName, "host_determination", mod.activityHostDetermination, timeout)
	mod.fn.recidivism = temporalutil.RegisterActivity(temporalWorker, ModuleName, "recidivism", mod.activityRecidivism, timeout)
	mod.fn.breakFixEffectiveness = temporalutil.RegisterActivity(temporalWorker, ModuleName, "calculate_breakfix_effectiveness", mod.activityBreakFixEffectiveness, timeout)
	mod.fn.meterRawSlurm = temporalutil.RegisterActivity(temporalWorker, ModuleName, "meter_raw_slurm", mod.activityMeterRawSlurm, timeout)
	mod.fn.irregularHosts = temporalutil.RegisterActivity(temporalWorker, ModuleName, "irregular_hosts", mod.activityIrregularHosts, timeout)
	mod.fn.isRecidivist = temporalutil.RegisterActivity(temporalWorker, ModuleName, "is_recidivist", mod.activityIsRecidivist, timeout)
	mod.fn.nodeRouted = temporalutil.RegisterActivity(temporalWorker, ModuleName, "node_routed", mod.activityNodeRouted, timeout)
	mod.fn.countNVLDomains = temporalutil.RegisterActivity(temporalWorker, ModuleName, "count_nvl_domains", mod.activityCountNVLDomains, timeout)
}

type (
	hostDeterminationInputArgs  struct{}
	hostDeterminationOutputArgs struct{}
)

const (
	logEventIrregularHost = "insights_irregular_host"
	logEventBrokenHost    = "insights_broken_host"
)

// activityHostDetermination calculates host determination for all hosts known to Slurm and produces metrics.
func (mod *Module) activityHostDetermination(ctx context.Context, _ hostDeterminationInputArgs) (*hostDeterminationOutputArgs, error) {
	determinations, slurmNodes, err := mod.collectHostDeterminations(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to determine hosts: %w", err)
	}

	clusterIDs := slurmClusterIDs(slurmNodes)
	if mod.slurmModule == nil {
		for _, d := range determinations {
			if d.ClusterID != "" && !slices.Contains(clusterIDs, d.ClusterID) {
				clusterIDs = append(clusterIDs, d.ClusterID)
			}
		}
	}

	for _, d := range determinations {
		if d.Determination != DeterminationBroken || d.Subdetermination != SubdeterminationBrokenUnassigned {
			continue
		}
		mod.logger.Info(logEventBrokenHost,
			"event", logEventBrokenHost,
			"cluster_id", d.ClusterID,
			"hostname", d.Hostname,
			"determination", d.Determination,
			"subdetermination", d.Subdetermination,
			"classification_path", d.ClassificationPath,
			"classification_detail", d.ClassificationDetail,
			"ticket", d.Ticket,
			"slurm_state", strings.Join(d.State, ","),
			"reason", d.Reason,
		)
	}

	// Sum up on a per cluster and determination basis
	now := time.Now()
	const countSeparator = " "
	countHosts := map[string]int64{}
	sumDuration := map[string]time.Duration{}
	for _, d := range determinations {
		groupingKey := d.ClusterID + countSeparator + d.Determination + countSeparator + d.Subdetermination // e.g. "example-site HEALTHY UTILIZED"
		countHosts[groupingKey]++
		if !d.LastBusy.IsZero() && d.LastBusy.Before(now) {
			sumDuration[groupingKey] += now.Sub(d.LastBusy)
		}
	}
	// Report metrics for all combos of cluster IDs and determinations
	for _, clusterID := range clusterIDs {
		for determination, subdeterminations := range determinationTree {
			for subdetermination := range subdeterminations {
				groupingKey := clusterID + countSeparator + determination + countSeparator + subdetermination // e.g. "example-site HEALTHY UTILIZED"
				count := countHosts[groupingKey]
				dur := sumDuration[groupingKey]
				mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
					GaugeName:  MetricDeterminationHosts,
					GaugeValue: count,
					AttributeValues: map[string]string{
						"determination":    determination,
						"subdetermination": subdetermination,
						"cluster_id":       clusterID,
					},
				})
				mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
					GaugeName:  MetricDeterminationOfflineDuration,
					GaugeValue: int64(dur.Seconds()),
					AttributeValues: map[string]string{
						"determination":    determination,
						"subdetermination": subdetermination,
						"cluster_id":       clusterID,
					},
				})
			}
		}
	}
	return &hostDeterminationOutputArgs{}, nil
}

type (
	recidivismInputArgs struct {
		Now time.Time
	}
	recidivismOutputArgs struct{}
)

func (mod *Module) activityRecidivism(ctx context.Context, args recidivismInputArgs) (*recidivismOutputArgs, error) {
	if mod.recidivismModule == nil {
		mod.logger.Warn("recidivism module not available for insights module. skipping recidivism calculation")
		return &recidivismOutputArgs{}, nil
	}

	recidivists, err := mod.recidivismModule.GetRecidivists(ctx, args.Now)
	if err != nil {
		return nil, fmt.Errorf("failed to get recidivists: %w", err)
	}

	// Publish zero as well, so consumers can distinguish an empty result from a failed calculation.
	if _, err := mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
		GaugeName:  MetricRecidivousHosts,
		GaugeValue: int64(len(recidivists)),
	}); err != nil {
		return nil, fmt.Errorf("failed to record recidivous host count: %w", err)
	}

	for hostname, recidivist := range recidivists {
		failureMode := "total_failures"
		if recidivist.RepeatClass != "" {
			failureMode = recidivist.RepeatClass
		}
		mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:  MetricRecidivousHostFailures,
			GaugeValue: int64(len(recidivist.FailureHistory)),
			AttributeValues: map[string]string{
				"cluster_id": recidivist.ClusterID,
				"hostname":   hostname,
				"mode":       failureMode,
			},
		})
	}
	return &recidivismOutputArgs{}, nil
}

// breakFixEffectivenessInputArgs is the arguments for the calculateBreakFixEffectiveness function.
type (
	breakFixEffectivenessInputArgs struct {
		From time.Time
		To   time.Time
	}
	breakFixEffectivenessOutputArgs struct {
		Next    time.Time
		Records []*BreakFixEffectiveness
	}
)

// activityBreakFixEffectiveness calculates the effectiveness of breakfix workflow runs.
func (mod *Module) activityBreakFixEffectiveness(ctx context.Context, args breakFixEffectivenessInputArgs) (*breakFixEffectivenessOutputArgs, error) {
	next, records, err := calculateBreakFixEffectiveness(ctx, args.From, args.To, mod.historyModule, mod.logger)
	if err != nil {
		return &breakFixEffectivenessOutputArgs{Next: args.From}, err
	}

	// Record the breakfix effectiveness metrics
	for _, e := range records {
		outcome := "fail"
		if e.Success {
			outcome = "success"
		}
		// Define common attribute values for metrics
		commonAttrs := map[string]string{
			"cluster_id":            e.ClusterID,
			"outcome":               outcome,
			"first_assignment":      e.FirstAssignment,
			"engineer_involved":     fmt.Sprintf("%t", e.AssignedToEngineerCount > 0),
			"operator_involved":     fmt.Sprintf("%t", e.AssignedToOperatorCount > 0),
			"provider_involved":     fmt.Sprintf("%t", e.AssignedToProviderCount > 0),
			"first_validation_type": e.FirstValidationType,
		}

		mod.metricsModule.RecordFloatHistogram(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName:   MetricBreakFixSuccessDuration,
			Value:           e.RemediationDuration.Seconds(),
			AttributeValues: commonAttrs,
		})

		mod.metricsModule.RecordFloatHistogram(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName:   MetricBreakFixOperatorDuration,
			Value:           e.TimeWithOperator.Seconds(),
			AttributeValues: commonAttrs,
		})

		mod.metricsModule.RecordFloatHistogram(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName:   MetricBreakFixEngineerDuration,
			Value:           e.TimeWithEngineer.Seconds(),
			AttributeValues: commonAttrs,
		})

		mod.metricsModule.RecordFloatHistogram(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName:   MetricBreakFixProviderDuration,
			Value:           e.TimeWithProvider.Seconds(),
			AttributeValues: commonAttrs,
		})

		mod.metricsModule.RecordFloatHistogram(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName:   MetricBreakFixAutomationAssignmentDuration,
			Value:           e.TimeWithAutomation.Seconds(),
			AttributeValues: commonAttrs,
		})

		if e.DrainToTriageDuration > 0 {
			mod.metricsModule.RecordFloatHistogram(ctx, metrics.RecordFloatHistogramArgs{
				HistogramName:   MetricBreakFixDrainToTriageDuration,
				Value:           e.DrainToTriageDuration.Seconds(),
				AttributeValues: map[string]string{"cluster_id": e.ClusterID},
			})
		}

		// Record validation status metrics
		commonAttrs["first_assignment_failure_attribution"] = e.FirstAssignmentFailureAttribution
		commonAttrs["first_assignment_healthcheck_msg"] = e.FirstAssignmentHealthcheckMessage
		commonAttrs["first_validation_message"] = e.FirstValidationMessage
		commonAttrs["first_validation_runbook"] = e.FirstValidationRunbook

		// use the combination of first_provider_validation=true | false and validation_status=pass | fail
		// to track the first provider validation and the validation status
		// update the commonAttrs to include the first_provider_validation and validation_status
		if e.FirstValidationFail > 0 {
			commonAttrs["first_provider_validation"] = "true"
			commonAttrs["validation_status"] = "FAIL"
			mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
				CounterName:     MetricBreakFixValidationStatus,
				IncrementValue:  int64(e.FirstValidationFail),
				AttributeValues: commonAttrs,
			})
		}

		if e.FirstValidationPass > 0 {
			commonAttrs["first_provider_validation"] = "true"
			commonAttrs["validation_status"] = "PASS"
			mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
				CounterName:     MetricBreakFixValidationStatus,
				IncrementValue:  int64(e.FirstValidationPass),
				AttributeValues: commonAttrs,
			})
		}

		if e.ValidationFail > 0 {
			commonAttrs["first_provider_validation"] = "false"
			commonAttrs["validation_status"] = "FAIL"
			mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
				CounterName:     MetricBreakFixValidationStatus,
				IncrementValue:  int64(e.ValidationFail),
				AttributeValues: commonAttrs,
			})
		}

		if e.ValidationPass > 0 {
			commonAttrs["first_provider_validation"] = "false"
			commonAttrs["validation_status"] = "PASS"
			mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
				CounterName:     MetricBreakFixValidationStatus,
				IncrementValue:  int64(e.ValidationPass),
				AttributeValues: commonAttrs,
			})
		}
	}

	return &breakFixEffectivenessOutputArgs{
		Records: records,
		Next:    next,
	}, nil
}

type (
	meterRawSlurmInputArgs  struct{}
	meterRawSlurmOutputArgs struct{}
)

// meterRawSlurm reports the raw host counts reported from Slurm on a per reservation, partition and state basis.
func (mod *Module) activityMeterRawSlurm(ctx context.Context, _ meterRawSlurmInputArgs) (_ *meterRawSlurmOutputArgs, err error) {
	slurmNodes, err := mod.getSlurmNodeData(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get Slurm data: %w", err)
	}
	done := map[string]bool{}
	for _, node := range slurmNodes {
		if done[node.ClusterID] {
			continue
		}
		done[node.ClusterID] = true
		// Process one cluster at a time
		mod.meterRawSlurmSingleCluster(ctx, node.ClusterID, slurmNodes)
	}
	return &meterRawSlurmOutputArgs{}, nil
}

func (mod *Module) meterRawSlurmSingleCluster(ctx context.Context, clusterID string, slurmNodes []*slurm.Node) {
	countInPartition := map[string]int{}
	countInState := map[string]int{}
	countInStateFlag := map[string]int{}
	countInReservation := map[string]int{}
	countTotal := 0
	countMultipleReservations := 0

	for _, node := range slurmNodes {
		// Operate only on the specified cluster
		if node.ClusterID != clusterID {
			continue
		}
		// Reservation stats
		for _, resv := range node.ActiveReservations {
			countInReservation[resv]++
		}
		if len(node.ActiveReservations) == 0 {
			// Host with no reservation
			countInReservation[""]++
		} else if len(node.ActiveReservations) > 1 {
			// Host with multiple reservations, meaning at least one of them is a maintenance reservation
			countMultipleReservations++
		}
		// Partition stats
		for _, part := range node.Partitions {
			countInPartition[part]++
		}
		if len(node.Partitions) == 0 {
			// Host not in any partition (unlikely)
			countInPartition[""]++
		}
		// State stats
		hasState := false
		for _, state := range node.ScontrolState {
			state = strings.ToUpper(state)
			switch state {
			// States
			case "ALLOCATED", "DOWN", "ERROR", "FUTURE", "IDLE", "MIXED", "UNKNOWN":
				countInState[state]++
				hasState = true
			// State flags
			// "CLOUD", "COMPLETING", "DRAIN", "DYNAMIC", "INVALID_REG", "MAINTENANCE", "NOT_RESPONDING", "PERFCTRS",
			// "POWER_DOWN", "POWERED_DOWN", "POWERING_DOWN", "POWERING_UP",
			// "PLANNED", "REBOOT_ISSUED", "REBOOT_REQUESTED", "RESERVED",
			default:
				countInStateFlag[state]++
			}
		}
		if !hasState {
			// Should never be the case because a host is always in a state
			countInState[""]++
		}

		countTotal++
	}

	// Record metrics
	for part, count := range countInPartition {
		mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:  MetricSlurmPartitionHosts,
			GaugeValue: int64(count),
			AttributeValues: map[string]string{
				"partition":  part,
				"cluster_id": clusterID,
			},
		})
	}
	for resv, count := range countInReservation {
		mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:  MetricSlurmReservationHosts,
			GaugeValue: int64(count),
			AttributeValues: map[string]string{
				"reservation": resv,
				"cluster_id":  clusterID,
			},
		})
	}
	for state, count := range countInState {
		mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:  MetricSlurmStateHosts,
			GaugeValue: int64(count),
			AttributeValues: map[string]string{
				"state":      state,
				"cluster_id": clusterID,
			},
		})
	}
	for stateFlag, count := range countInStateFlag {
		mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:  MetricSlurmStateFlagHosts,
			GaugeValue: int64(count),
			AttributeValues: map[string]string{
				"state_flag": stateFlag,
				"cluster_id": clusterID,
			},
		})
	}
	mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
		GaugeName:  MetricSlurmHosts,
		GaugeValue: int64(countTotal),
		AttributeValues: map[string]string{
			"cluster_id": clusterID,
		},
	})
	mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
		GaugeName:  MetricSlurmMultipleReservationHosts,
		GaugeValue: int64(countMultipleReservations),
		AttributeValues: map[string]string{
			"cluster_id": clusterID,
		},
	})
}

type (
	irregularHostsInputArgs  struct{}
	irregularHostsOutputArgs struct{}
)

// activityIrregularHosts produces metrics for all irregular hosts
func (mod *Module) activityIrregularHosts(ctx context.Context, _ irregularHostsInputArgs) (*irregularHostsOutputArgs, error) {
	irregularHosts, slurmNodes, err := mod.collectIrregularHosts(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to produce irregular hosts: %w", err)
	}

	clusterIDs := slurmClusterIDs(slurmNodes)
	if mod.slurmModule == nil {
		for _, d := range irregularHosts {
			if d.ClusterID != "" && !slices.Contains(clusterIDs, d.ClusterID) {
				clusterIDs = append(clusterIDs, d.ClusterID)
			}
		}
	}

	// Keep metric labels for clusters whose only irregularity is suppressed.
	irregularHosts = mod.filterIrregularHosts(irregularHosts)
	for _, h := range irregularHosts {
		mod.logger.Info(logEventIrregularHost,
			"event", logEventIrregularHost,
			"cluster_id", h.ClusterID,
			"hostname", h.Hostname,
			"irregularity", h.Irregularity,
			"classification_path", h.ClassificationPath,
			"classification_detail", h.ClassificationDetail,
			"ticket", h.Ticket,
			"slurm_state", strings.Join(h.State, ","),
			"reason", h.Reason,
		)
	}

	// Sum up on a per cluster and irregularity basis
	const countSeparator = " "
	countHosts := map[string]int64{}
	for _, d := range irregularHosts {
		groupingKey := d.ClusterID + countSeparator + d.Irregularity // e.g. "example-site CLOSED_WORKFLOW"
		countHosts[groupingKey]++
	}

	// Report metrics for all combos of cluster IDs and irregularities
	for _, clusterID := range clusterIDs {
		for irregularity := range irregularitySet {
			groupingKey := clusterID + countSeparator + irregularity // e.g. "example-site CLOSED_WORKFLOW"
			count := countHosts[groupingKey]
			mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
				GaugeName:  MetricIrregularHosts,
				GaugeValue: count,
				AttributeValues: map[string]string{
					"irregularity": irregularity,
					"cluster_id":   clusterID,
				},
			})
		}
	}
	return &irregularHostsOutputArgs{}, nil
}

// slurmClusterIDs derives metric labels from the input to classification.
// Results can include history-only hosts or omit quiet clusters.
func slurmClusterIDs(slurmData []*slurm.Node) []string {
	var clusterIDs []string
	found := map[string]bool{}
	for _, node := range slurmData {
		if !found[node.ClusterID] {
			found[node.ClusterID] = true
			clusterIDs = append(clusterIDs, node.ClusterID)
		}
	}
	return clusterIDs
}

type isRecidivistInputArgs struct {
	ClusterID   string
	Hostname    string
	WindowHours int
	RepeatCount int
	Now         time.Time
}

type isRecidivistOutputArgs struct {
	IsRecidivist bool
}

// activityIsRecidivist checks if a node is a recidivist.
func (mod *Module) activityIsRecidivist(ctx context.Context, input isRecidivistInputArgs) (*isRecidivistOutputArgs, error) {
	fromTime := input.Now.Add(-time.Duration(input.WindowHours) * time.Hour)
	_, records, err := mod.historyModule.Query(ctx, history.QueryConditions{
		EventTypes: []string{history.ENTERED_BREAKFIX},
		ClusterID:  input.ClusterID,
		Hostname:   input.Hostname,
		FromTime:   fromTime,
		ToTime:     input.Now,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query node history: %w", err)
	}
	isRecidivist := len(records) >= input.RepeatCount
	return &isRecidivistOutputArgs{IsRecidivist: isRecidivist}, nil
}

type nodeRoutedInputArgs struct {
	From           time.Time
	To             time.Time
	LastReportedAt time.Time
}

type nodeRoutedOutputArgs struct {
	Summary *NodeRoutedSummary
}

// activityNodeRouted calculates the node routed metrics.
func (mod *Module) activityNodeRouted(ctx context.Context, args nodeRoutedInputArgs) (*nodeRoutedOutputArgs, error) {
	summary, err := mod.calculateNodeRoutedRecords(ctx, args.From, args.To, args.LastReportedAt)
	if err != nil {
		return nil, fmt.Errorf("failed to calculate node routed: %w", err)
	}

	// Record the node routed metrics (gauges)
	mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
		GaugeName:  MetricNodeRoutedRecords,
		GaugeValue: int64(summary.RoutedCount),
		AttributeValues: map[string]string{
			"cluster_id": summary.ClusterID,
			"outcome":    "routed",
		},
	})

	mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
		GaugeName:  MetricNodeRoutedRecords,
		GaugeValue: int64(summary.ErrorCount),
		AttributeValues: map[string]string{
			"cluster_id": summary.ClusterID,
			"outcome":    "error",
		},
	})

	mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
		GaugeName:  MetricNodeRoutedRecords,
		GaugeValue: int64(summary.NoDecisionCount),
		AttributeValues: map[string]string{
			"cluster_id": summary.ClusterID,
			"outcome":    "no_decision",
		},
	})

	// Record the nodes routed metrics (counters)
	mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
		CounterName:    MetricNodesRoutedTotal,
		IncrementValue: int64(summary.CounterRouted),
		AttributeValues: map[string]string{
			"cluster_id": summary.ClusterID,
			"outcome":    "routed",
		},
	})

	mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
		CounterName:    MetricNodesRoutedTotal,
		IncrementValue: int64(summary.CounterError),
		AttributeValues: map[string]string{
			"cluster_id": summary.ClusterID,
			"outcome":    "error",
		},
	})
	mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
		CounterName:    MetricNodesRoutedTotal,
		IncrementValue: int64(summary.CounterNoDecision),
		AttributeValues: map[string]string{
			"cluster_id": summary.ClusterID,
			"outcome":    "no_decision",
		},
	})

	// Compute the node routed correctly count by route class and outcome
	type routeKey struct {
		Class   RouteClass
		Outcome RouteResult
	}
	correctness := map[routeKey]int64{}
	correctnessNewRecords := map[routeKey]int64{}

	for _, records := range summary.RoutedRecords {
		for _, record := range records {
			key := routeKey{record.RouteClass, record.RoutedResult}
			correctness[key]++
			if record.OccurredAt.After(args.LastReportedAt) {
				correctnessNewRecords[key]++
			}
		}
	}

	// Record the node routed correctly metrics, iterating over all possible
	// values so that we get a series with 0 instead of just missing data for
	// any combinations that haven't been seen yet.
	for _, routeClass := range AllRouteClasses {
		for _, outcome := range AllRouteResults {
			key := routeKey{routeClass, outcome}
			attrs := map[string]string{
				"cluster_id":  summary.ClusterID,
				"route_class": string(routeClass),
				"outcome":     string(outcome),
			}
			mod.metricsModule.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
				GaugeName:       MetricNodeRoutedCorrectly,
				GaugeValue:      correctness[key],
				AttributeValues: attrs,
			})
			mod.metricsModule.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
				CounterName:     MetricNodesRoutedCorrectlyTotal,
				IncrementValue:  correctnessNewRecords[key],
				AttributeValues: attrs,
			})
		}
	}
	return &nodeRoutedOutputArgs{Summary: summary}, nil
}
