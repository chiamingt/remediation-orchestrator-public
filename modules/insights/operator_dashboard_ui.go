// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"net/http"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
)

type nodeCounts struct {
	KnownNodes        int
	NodesInBreakfix   int
	NodesWithProvider int
	NodesWithOperator int
}

// nodesRoutedGaugeData is the JSON payload embedded in the operator dashboard
// for the Nodes Routed gauge component. Field names match the TS reader.
type nodesRoutedGaugeData struct {
	RoutedCount     int64 `json:"routed_count"`
	ErrorCount      int64 `json:"error_count"`
	NoDecisionCount int64 `json:"no_decision_count"`
}

// operatorDashboardGauges bundles every inline JSON payload the operator
// dashboard's gauges read. The mount-IDs and script-IDs live in the template
// and the TS configs; Go only owns the data shapes.
type operatorDashboardGauges struct {
	NodesRouted      nodesRoutedGaugeData
	DashboardMetrics DashboardMetrics
}

// nodeRoutedSeriesPoint is one (time, percentage) sample embedded on the
// operator dashboard for the Node Routed line chart. Percentage is null
// (omitted from JSON) when the bucket has no decisions to report.
type nodeRoutedSeriesPoint struct {
	BucketStart time.Time `json:"bucket_start"`
	Percentage  *float64  `json:"percentage,omitempty"`
}

// chartSeriesEnvelope wraps the metadata every line chart on the dashboard
// shares (time window + bucket width) around a typed slice of points. The
// point type varies per chart; the envelope keeps the JSON shape uniform so
// the frontend readers only need one parser per chart.
type chartSeriesEnvelope[P any] struct {
	From     time.Time `json:"from"`
	To       time.Time `json:"to"`
	BucketMs int64     `json:"bucket_ms"`
	Points   []P       `json:"points"`
}

// chartRangeOption is one entry in the dashboard's range-selector
// segmented button. `Active` flags the currently-rendered option for styling.
type chartRangeOption struct {
	Key    string // matches `?range=` query param
	Label  string // user-facing button text
	Active bool
}

type operatorDashboardPageData struct {
	Title            string
	Description      string
	NodeCounts       nodeCounts
	Gauges           operatorDashboardGauges
	NodeRoutedSeries chartSeriesEnvelope[nodeRoutedSeriesPoint]
	MTTRSeries       chartSeriesEnvelope[MTTRBucket]
	// MTTRD95Seconds is the 95th-percentile repair duration across all
	// fully-automated cycles in the selected window. Used as the gauge ceiling
	// so the arc self-calibrates to the actual repair distribution. Nil when
	// there are no completed repairs in the window.
	MTTRD95Seconds  *float64
	ChartRanges     []chartRangeOption
	OverdueProvider overdueProviderGaugeData
	// RunningWorkflowsByScript is the count of currently-RUNNING workflows grouped by
	// script name. Empty when no workflows are active.
	RunningWorkflowsByScript []WorkflowScriptCount
	// RunningWorkflowsByName is the count of currently-RUNNING workflows
	// grouped by workflow function name (register_workflow function name).
	RunningWorkflowsByName []WorkflowNameCount
	WorkflowTimeSeries     chartSeriesEnvelope[WorkflowTimeSeriesBucket]
	LastUpdated            time.Time
}

// overdueProviderGaugeData is the JSON payload embedded for the Overdue
// Provider Nodes gauge. The TS gauge reads OverdueCount / TotalCount as the
// ratio. NodeListText and WithinThresholdNodeListText drive the segment hover
// tooltips so operators can see which hostnames are in each bucket without
// leaving the dashboard. ThresholdDays surfaces the assignment cutoff.
//
// TotalCount is the count of nodes currently with an unresolved
// ASSIGNED_TO_PROVIDER (not the broader NodesWithProvider from
// HostDetermination); using the same denominator the numerator was filtered
// from keeps the gauge's percentage interpretable.
type overdueProviderGaugeData struct {
	OverdueCount                int    `json:"overdue_count"`
	TotalCount                  int    `json:"total_count"`
	ThresholdDays               int    `json:"threshold_days"`
	NodeListText                string `json:"node_list_text"`
	WithinThresholdNodeListText string `json:"within_threshold_node_list_text"`
}

// rangeSpec maps a `?range=` value to the lookback window and bucket size.
// Bucket sizes are tuned to keep the rendered line between ~100 and ~200
// points so the chart stays smooth without overplotting.
type rangeSpec struct {
	window     time.Duration
	bucketSize time.Duration
}

// Minimum bucket size is 1h regardless of range, so the underlying SQL query
// (when we eventually push bucketing into Postgres) can use date_trunc('hour',
// occurred_at) without sub-hour aggregation. Larger ranges step up the bucket
// to keep the rendered line under ~200 points.
var chartRangeSpecs = map[string]rangeSpec{
	"1d":  {window: 24 * time.Hour, bucketSize: time.Hour},
	"3d":  {window: 3 * 24 * time.Hour, bucketSize: time.Hour},
	"7d":  {window: 7 * 24 * time.Hour, bucketSize: time.Hour},
	"14d": {window: 14 * 24 * time.Hour, bucketSize: 3 * time.Hour},
	"30d": {window: 30 * 24 * time.Hour, bucketSize: 6 * time.Hour},
}

// chartRangeOrder pins button rendering order; map iteration is random.
var chartRangeOrder = []string{"1d", "3d", "7d", "14d", "30d"}

const defaultChartRange = "1d"

// resolveRange returns the spec for the user-supplied `?range=` value, the
// canonical key (after defaulting), and the rendered button list.
func resolveRange(raw string) (rangeSpec, string, []chartRangeOption) {
	key := raw
	if _, ok := chartRangeSpecs[key]; !ok {
		key = defaultChartRange
	}
	options := make([]chartRangeOption, 0, len(chartRangeOrder))
	for _, k := range chartRangeOrder {
		options = append(options, chartRangeOption{
			Key:    k,
			Label:  k,
			Active: k == key,
		})
	}
	return chartRangeSpecs[key], key, options
}

func (d operatorDashboardPageData) PageTitle() string {
	return d.Title
}

func (d operatorDashboardPageData) PageDescription() string {
	return d.Description
}

func computeNodeCounts(determinations []*HostDetermination) nodeCounts {
	counts := nodeCounts{
		KnownNodes: len(determinations),
	}
	for _, determination := range determinations {
		if determination.Determination == DeterminationBroken {
			counts.NodesInBreakfix++

			if determination.Subdetermination == SubdeterminationBrokenProvider {
				counts.NodesWithProvider++
			}
			if determination.Subdetermination == SubdeterminationBrokenOperator {
				counts.NodesWithOperator++
			}
		}
	}
	return counts
}

func nodeRoutedGaugeFromBuckets(buckets []NodeRoutedBucket) nodesRoutedGaugeData {
	var g nodesRoutedGaugeData
	for _, b := range buckets {
		g.RoutedCount += b.RoutedCount
		g.ErrorCount += b.ErrorCount
		g.NoDecisionCount += b.NoDecisionCount
	}
	return g
}

func bucketsToSeriesPoints(buckets []NodeRoutedBucket) []nodeRoutedSeriesPoint {
	points := make([]nodeRoutedSeriesPoint, len(buckets))
	for i, b := range buckets {
		total := b.RoutedCount + b.ErrorCount + b.NoDecisionCount
		points[i] = nodeRoutedSeriesPoint{BucketStart: b.BucketStart}
		if total > 0 {
			pct := 100 * float64(b.RoutedCount) / float64(total)
			points[i].Percentage = &pct
		}
	}
	return points
}

// registerOperatorDashboardRoutes registers operator dashboard routes.
func (mod *Module) registerOperatorDashboardRoutes(mux *authz.AuthorizedMux) {
	mux.HandleFunc("GET /dashboards/operator", rbac.ScopeNodeView, mod.uiOperatorDashboard)
}

// uiOperatorDashboard serves the /dashboards/operator endpoint.
func (mod *Module) uiOperatorDashboard(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	brokenNodes, err := mod.historyModule.BrokenNodes(ctx)
	if err != nil {
		mod.logger.Error("failed to load broken node history for operator dashboard", "error", err)
		htmlutil.WriteInternalServerError(w, r, "failed to load operator dashboard data")
		return
	}

	now := time.Now()
	q := r.URL.Query()
	spec, _, rangeOptions := resolveRange(q.Get("range"))
	// Align chart window to bucket boundaries so axis ticks land on clean times.
	seriesTo := now.UTC().Truncate(spec.bucketSize).Add(spec.bucketSize)
	seriesFrom := seriesTo.Add(-spec.window)

	var (
		determinations     []*HostDetermination
		buckets            []NodeRoutedBucket
		mttrBuckets        []MTTRBucket
		mttrP95Seconds     *float64
		runningByScript    []WorkflowScriptCount
		runningByName      []WorkflowNameCount
		workflowTimeSeries []WorkflowTimeSeriesBucket
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		determinations, _, err = mod.hostDeterminationFrom(gctx, brokenNodes)
		return err
	})
	g.Go(func() error {
		var err error
		buckets, err = mod.calculateNodeRoutedTimeSeries(gctx, seriesFrom, seriesTo, spec.bucketSize)
		return err
	})
	g.Go(func() error {
		var err error
		mttrBuckets, mttrP95Seconds, err = mod.calculateMTTRTimeSeries(gctx, seriesFrom, seriesTo, spec.bucketSize)
		return err
	})
	g.Go(func() error {
		var err error
		runningByScript, err = mod.runningWorkflowCountsByScript(gctx)
		return err
	})
	g.Go(func() error {
		var err error
		runningByName, err = mod.runningWorkflowCountsByWorkflowName(gctx)
		return err
	})
	g.Go(func() error {
		var err error
		workflowTimeSeries, err = mod.calculateWorkflowTimeSeries(gctx, seriesFrom, seriesTo, spec.bucketSize)
		return err
	})

	if err := g.Wait(); err != nil {
		mod.logger.Error("failed to load operator dashboard data", "error", err)
		htmlutil.WriteInternalServerError(w, r, "failed to load operator dashboard data")
		return
	}

	routedGauge := nodeRoutedGaugeFromBuckets(buckets)

	thresholdHours := mod.cfg.DashboardConfig.OverdueProviderThresholdHours
	overdueNodes, withinThresholdNodes, totalWithProvider := computeOverdueProviderNodes(brokenNodes, now, time.Duration(thresholdHours)*time.Hour)

	data := operatorDashboardPageData{
		Title:       "Operator Dashboard",
		Description: "Cluster health, node routing, and workflow performance",
		NodeCounts:  computeNodeCounts(determinations),
		Gauges: operatorDashboardGauges{
			NodesRouted:      routedGauge,
			DashboardMetrics: computeDashboardMetrics(determinations),
		},
		NodeRoutedSeries: chartSeriesEnvelope[nodeRoutedSeriesPoint]{
			From:     seriesFrom.UTC(),
			To:       seriesTo,
			BucketMs: spec.bucketSize.Milliseconds(),
			Points:   bucketsToSeriesPoints(buckets),
		},
		MTTRSeries: chartSeriesEnvelope[MTTRBucket]{
			From:     seriesFrom.UTC(),
			To:       seriesTo,
			BucketMs: spec.bucketSize.Milliseconds(),
			Points:   mttrBuckets,
		},
		MTTRD95Seconds:           mttrP95Seconds,
		ChartRanges:              rangeOptions,
		RunningWorkflowsByScript: runningByScript,
		RunningWorkflowsByName:   runningByName,
		WorkflowTimeSeries: chartSeriesEnvelope[WorkflowTimeSeriesBucket]{
			From:     seriesFrom,
			To:       seriesTo,
			BucketMs: spec.bucketSize.Milliseconds(),
			Points:   workflowTimeSeries,
		},
		OverdueProvider: overdueProviderGaugeData{
			OverdueCount:                len(overdueNodes),
			TotalCount:                  totalWithProvider,
			ThresholdDays:               thresholdHours / 24,
			NodeListText:                nodeListText(overdueNodes),
			WithinThresholdNodeListText: nodeListText(withinThresholdNodes),
		},
		LastUpdated: now,
	}
	htmlutil.RenderTemplate(ctx, templateFS, "templates/operator_dashboard.html", w, data)
}
