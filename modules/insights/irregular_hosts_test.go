// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

var _ client.Client = (*fakeIrregularHostsTemporalClient)(nil)

type fakeIrregularHostsTemporalClient struct {
	client.Client
	onNextListWorkflow func()
	requests           []*workflowservice.ListWorkflowExecutionsRequest
	responses          []*workflowservice.ListWorkflowExecutionsResponse
	err                error
}

func (f *fakeIrregularHostsTemporalClient) ListWorkflow(_ context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	if f.onNextListWorkflow != nil {
		f.onNextListWorkflow()
		f.onNextListWorkflow = nil
	}
	f.requests = append(f.requests, request)
	if len(f.requests) > len(f.responses) {
		if f.err != nil {
			return nil, f.err
		}
		return nil, fmt.Errorf("unexpected ListWorkflow call %d", len(f.requests))
	}
	return f.responses[len(f.requests)-1], nil
}

func workflowExecutionForTenant(workflowID, tenantUUID string) *workflowpb.WorkflowExecutionInfo {
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			core.SearchAttributeTenantUUID: {Data: []byte(`"` + tenantUUID + `"`)},
		}},
	}
}

func TestInsights_IrregularHosts(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	timePoint := func(i int) time.Time {
		return now.Add(time.Minute * time.Duration(i))
	}
	urs, err := ParseRuleset([]string{
		`partition   !~ ^batch$ => NOT_GPU`,
		`reservation !~ ^(demo_triage|)$ => EXCLUDED`,
		`reason      =~ \[M\] => MAINTENANCE `,
	})
	if err != nil {
		t.Fatal(err)
	}
	mod := &Module{
		urs: urs,
		cfg: &ModuleConfig{AutomationPolicy: AutomationPolicy{
			ExcludedReasonPrefixes: []string{"[J]", "[M]", "[T]"},
			ReasonMarkers:          []string{"[A]"},
		}},
	}

	history := map[int][]*history.NodeHistory{
		// UNATTENDED
		1: {
			{
				CreatedAt:  timePoint(-60),
				OccurredAt: timePoint(-60),
				Hostname:   "node-001-001",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{},
				ClusterID:  "cluster-001",
			},
		},
		// HEALTHY
		2: {
			{
				CreatedAt:  timePoint(-60),
				OccurredAt: timePoint(-60),
				Hostname:   "node-001-011",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{},
				ClusterID:  "cluster-001",
			},
			{
				CreatedAt:  timePoint(-58),
				OccurredAt: timePoint(-58),
				Hostname:   "node-001-011",
				EventType:  history.ASSIGNED_TO_ENGINEER,
				Tags: map[string]string{
					"ticket":   "ENG-123",
					"resolved": "false",
					"status":   "OPEN",
				},
				ClusterID: "cluster-001",
			},
		},
		3: {
			{
				CreatedAt:  timePoint(-60),
				OccurredAt: timePoint(-60),
				Hostname:   "node-001-012",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{},
				ClusterID:  "cluster-001",
			},
			{
				CreatedAt:  timePoint(-58),
				OccurredAt: timePoint(-58),
				Hostname:   "node-001-012",
				EventType:  history.DIAGNOSED,
				Tags: map[string]string{
					"reason": "gpu",
				},
				ClusterID: "cluster-001",
			},
		},
		// PROTRACTED
		5: {
			{
				CreatedAt:  timePoint(-24 * 60),
				OccurredAt: timePoint(-24 * 60),
				Hostname:   "node-001-031",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{},
				ClusterID:  "cluster-001",
			},
			{
				CreatedAt:  timePoint(-23 * 60),
				OccurredAt: timePoint(-23 * 60),
				Hostname:   "node-001-031",
				EventType:  history.DIAGNOSED,
				Tags: map[string]string{
					"reason": "gpu",
				},
				ClusterID: "cluster-001",
			},
			{
				CreatedAt:  timePoint(-22 * 60),
				OccurredAt: timePoint(-22 * 60),
				Hostname:   "node-001-031",
				EventType:  history.ASSIGNED_TO_ENGINEER,
				Tags: map[string]string{
					"ticket":   "ENG-123",
					"resolved": "false",
					"status":   "OPEN",
				},
				ClusterID: "cluster-001",
			},
			{
				CreatedAt:  timePoint(-21 * 60),
				OccurredAt: timePoint(-21 * 60),
				Hostname:   "node-001-031",
				EventType:  history.ASSIGNED_TO_ENGINEER,
				Tags: map[string]string{
					"ticket":   "ENG-123",
					"resolved": "true",
					"status":   "CLOSED",
				},
				ClusterID: "cluster-001",
			},
		},
		// NO_REASON_TAG
		6: {
			{
				CreatedAt:  timePoint(-60),
				OccurredAt: timePoint(-60),
				Hostname:   "node-001-041",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{},
				ClusterID:  "cluster-001",
			},
		},
		// Reserved for node-001-081, no broken history records
		8: {},
		// NO_REASON_TAG, Broken node in FUTURE state
		9: {
			{
				CreatedAt:  timePoint(-23 * 60),
				OccurredAt: timePoint(-23 * 60),
				Hostname:   "node-001-091",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{},
				ClusterID:  "cluster-001",
			},
		},
		// MAINTENANCE_OWNERSHIP_CONFLICT
		10: {
			{
				CreatedAt:  timePoint(-60),
				OccurredAt: timePoint(-60),
				Hostname:   "node-001-101",
				EventType:  history.ENTERED_BREAKFIX,
				Tags:       map[string]string{"reason": "operator_triage"},
				ClusterID:  "cluster-001",
			},
			{
				CreatedAt:  timePoint(-58),
				OccurredAt: timePoint(-58),
				Hostname:   "node-001-101",
				EventType:  history.ASSIGNED_TO_ENGINEER,
				Tags: map[string]string{
					"ticket":   "TICKET-456",
					"resolved": "false",
					"status":   "OPEN",
				},
				ClusterID: "cluster-001",
			},
			{
				CreatedAt:  timePoint(-57),
				OccurredAt: timePoint(-57),
				Hostname:   "node-001-101",
				EventType:  history.DIAGNOSED,
				Tags: map[string]string{
					"component":      "gcp_maintenance_ownership",
					"ownership_tags": "J,T",
					"reason":         maintenanceOwnershipConflictReason,
				},
				ClusterID: "cluster-001",
			},
		},
	}
	nodes := []*slurm.Node{
		// UNATTENDED
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-001",
			ScontrolState:      []string{"IDLE"},
			ActiveReservations: []string{},
			Partitions:         []string{"cpu"},
			Reason:             "",
			LastBusyAt:         timePoint(-1),
		},
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-002",
			ScontrolState:      []string{"IDLE"},
			ActiveReservations: []string{},
			Partitions:         []string{"cpu"},
			Reason:             "",
			LastBusyAt:         timePoint(-1),
		},
		// HEALTHY
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-011",
			ScontrolState:      []string{"ALLOCATED"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "",
			LastBusyAt:         timePoint(-1),
		},
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-012",
			ScontrolState:      []string{"MIXED"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "",
			LastBusyAt:         timePoint(-1),
		},
		// PROTRACTED
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-031",
			ScontrolState:      []string{"DOWN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "",
			LastBusyAt:         timePoint(-24 * 60),
		},
		// NO_REASON_TAG
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-041",
			ScontrolState:      []string{"DOWN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "should have an |A| tag here",
			LastBusyAt:         timePoint(-60),
		},
		// NOT_PICKED_UP
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-051",
			ScontrolState:      []string{"DOWN", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "failure",
			LastBusyAt:         timePoint(-4 * 60), // 3h grace
		},
		// RESIDUE_REASON_TAG
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-061",
			ScontrolState:      []string{"DOWN", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "[A] in automation; failure",
			LastBusyAt:         timePoint(-1),
		},
		// Node in FUTURE state without broken history will not be checked for irregularities
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-081",
			ScontrolState:      []string{"FUTURE"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "",
			LastBusyAt:         timePoint(-1),
		},
		// Node in FUTURE state with broken history will not be checked for irregularities
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-091",
			ScontrolState:      []string{"FUTURE"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "",
			LastBusyAt:         timePoint(-1),
		},
		// UNKNOWN node with old last_busy_at -- should NOT be flagged as NOT_PICKED_UP
		// because the breakfix getDrainedNodes query excludes UNKNOWN nodes
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-052",
			ScontrolState:      []string{"UNKNOWN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "Not responding",
			LastBusyAt:         timePoint(-4 * 60),
		},
		// MAINTENANCE_OWNERSHIP_CONFLICT
		{
			ClusterID:          "cluster-001",
			NodeID:             "node-001-101",
			ScontrolState:      []string{"DOWN", "DRAIN"},
			ActiveReservations: []string{"engineer_triage"},
			Partitions:         []string{"batch"},
			Reason:             "[J] engineer ticket; [T] operator hold",
			LastBusyAt:         timePoint(-60),
		},
	}

	// Simulate the set of nodes that GetDrainedNodesCtx would return (matching getDrainedNodes SQL filter).
	// Must have DOWN or DRAIN, must NOT have ALLOCATED, MIXED, UNKNOWN, or FUTURE.
	drainedNodes := map[string]bool{
		"cluster-001 node-001-031": true, // DOWN
		"cluster-001 node-001-041": true, // DOWN
		"cluster-001 node-001-051": true, // DOWN DRAIN
		"cluster-001 node-001-061": true, // DOWN DRAIN
		"cluster-001 node-001-101": true, // DOWN DRAIN
	}

	// hostname -> irregularity
	expected := map[string]string{
		"node-001-001": "UNATTENDED",
		"node-001-002": "",
		"node-001-011": "HEALTHY",
		"node-001-012": "HEALTHY",
		"node-001-031": "PROTRACTED",
		"node-001-041": "NO_REASON_TAG",
		"node-001-051": "NOT_PICKED_UP",
		"node-001-061": "RESIDUAL_REASON_TAG",
		"node-001-081": "",
		"node-001-091": "",
		"node-001-052": "",
		"node-001-101": IrregularityMaintenanceOwnershipConflict,
	}
	expectedPaths := map[string]string{
		"node-001-001": "irregular.broken.UNATTENDED.unattended_ruleset",
		"node-001-011": "irregular.broken.HEALTHY.slurm_not_down",
		"node-001-012": "irregular.broken.HEALTHY.slurm_not_down",
		"node-001-031": "irregular.broken.PROTRACTED.automation_duration",
		"node-001-041": "irregular.broken.NO_REASON_TAG.missing_reason_marker",
		"node-001-051": "irregular.broken.NOT_PICKED_UP.excluded_reason_prefix",
		"node-001-061": "irregular.not_broken.RESIDUAL_REASON_TAG.without_breakfix_history",
		"node-001-101": "irregular.broken.MAINTENANCE_OWNERSHIP_CONFLICT.history_marker",
	}
	actual := map[string]string{}
	actualPaths := map[string]string{}
	actualDetails := map[string]string{}
	actualTickets := map[string]string{}
	irregularities := mod.checkAllHostsForIrregularities(ctx, nodes, history, drainedNodes)
	for _, node := range irregularities {
		actual[node.Hostname] = node.Irregularity
		actualPaths[node.Hostname] = node.ClassificationPath
		actualDetails[node.Hostname] = node.ClassificationDetail
		actualTickets[node.Hostname] = node.Ticket
		if !irregularitySet[node.Irregularity] {
			t.Fatalf("Irregularity %s not includes in set of known irregularities", node.Irregularity)
		}
	}
	for k, v := range expected {
		if actual[k] != v {
			t.Fatalf("Expected %s, got %s for %s", v, actual[k], k)
		}
	}
	for hostname, expectedPath := range expectedPaths {
		if actualPaths[hostname] != expectedPath {
			t.Errorf("ClassificationPath for %s: got %q, want %q", hostname, actualPaths[hostname], expectedPath)
		}
	}
	if actualDetails["node-001-101"] != "J,T" {
		t.Errorf("ClassificationDetail for node-001-101: got %q, want %q", actualDetails["node-001-101"], "J,T")
	}
	if actualTickets["node-001-101"] != "TICKET-456" {
		t.Errorf("Ticket for node-001-101: got %q, want %q", actualTickets["node-001-101"], "TICKET-456")
	}
}

func TestInsights_WorkflowIDDoesNotSetIrregularity(t *testing.T) {
	now := time.Now()
	mod := &Module{cfg: &ModuleConfig{}}
	nodes := []*slurm.Node{
		{ClusterID: "cluster-001", NodeID: "node-broken", ScontrolState: []string{"DOWN"}, Partitions: []string{"batch"}, LastBusyAt: now.Add(-time.Minute)},
		{ClusterID: "cluster-001", NodeID: "node-exited", ScontrolState: []string{"IDLE"}, Partitions: []string{"batch"}, LastBusyAt: now.Add(-time.Minute)},
	}
	recentBreakfixes := map[int][]*history.NodeHistory{
		1: {{
			CreatedAt:  now.Add(-time.Hour),
			OccurredAt: now.Add(-time.Hour),
			Hostname:   "node-broken",
			ClusterID:  "cluster-001",
			EventType:  history.ENTERED_BREAKFIX,
			WorkflowID: `__test:BOGUS"><img src=x onerror=alert(1)>`,
		}},
		2: {
			{
				CreatedAt:  now.Add(-2 * time.Hour),
				OccurredAt: now.Add(-2 * time.Hour),
				Hostname:   "node-exited",
				ClusterID:  "cluster-001",
				EventType:  history.ENTERED_BREAKFIX,
				WorkflowID: "__test:BOGUS",
			},
			{
				CreatedAt:  now.Add(-time.Hour),
				OccurredAt: now.Add(-time.Hour),
				Hostname:   "node-exited",
				ClusterID:  "cluster-001",
				EventType:  history.EXITED_BREAKFIX,
				WorkflowID: "__test:BOGUS",
			},
		},
	}

	for _, irr := range mod.checkAllHostsForIrregularities(t.Context(), nodes, recentBreakfixes, nil) {
		if !irregularitySet[irr.Irregularity] {
			t.Errorf("%s: workflow ID set unknown irregularity %q (path %q)", irr.Hostname, irr.Irregularity, irr.ClassificationPath)
		}
	}
}

func TestInsights_SkipNoWorkflow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		cfg            *ModuleConfig
		wantNoWorkflow bool
	}{
		{name: "no configuration", wantNoWorkflow: true},
		{name: "default configuration", cfg: &ModuleConfig{}, wantNoWorkflow: true},
		{name: "skip enabled", cfg: &ModuleConfig{SkipNoWorkflow: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.cfg != nil {
				tc.cfg.InitDefaults()
			}
			temporalClient := &fakeIrregularHostsTemporalClient{responses: []*workflowservice.ListWorkflowExecutionsResponse{{
				Executions: []*workflowpb.WorkflowExecutionInfo{
					{Execution: &commonpb.WorkflowExecution{WorkflowId: "workflow-healthy-host"}},
					{Execution: &commonpb.WorkflowExecution{WorkflowId: "workflow-residual-host"}},
				},
			}}}
			ctx := temporalutil.WithClient(t.Context(), temporalClient)
			old := time.Now().Add(-4 * time.Hour)
			recentBreakfixes := map[int][]*history.NodeHistory{
				1: {{Hostname: "missing-workflow-host", EventType: history.ENTERED_BREAKFIX, WorkflowID: "workflow-missing-host", OccurredAt: old}},
				2: {{Hostname: "healthy-host", EventType: history.ENTERED_BREAKFIX, WorkflowID: "workflow-healthy-host", OccurredAt: old}},
				3: {
					{Hostname: "residual-host", EventType: history.ENTERED_BREAKFIX, WorkflowID: "workflow-residual-host", OccurredAt: old},
					{Hostname: "residual-host", EventType: history.EXITED_BREAKFIX, WorkflowID: "workflow-residual-host", OccurredAt: time.Now()},
				},
			}
			nodes := []*slurm.Node{
				{NodeID: "missing-workflow-host", ScontrolState: []string{"IDLE"}},
				{NodeID: "healthy-host", ScontrolState: []string{"IDLE"}},
				{NodeID: "residual-host", ScontrolState: []string{"IDLE"}},
				{NodeID: "unhandled-host", ScontrolState: []string{"DOWN"}, LastBusyAt: old, ReasonChangedAt: old},
			}
			mod := &Module{cfg: tc.cfg, logger: slogt.New(t)}
			actual := map[string]string{}
			hosts := mod.checkAllHostsForIrregularities(ctx, nodes, recentBreakfixes, nil)
			for _, host := range mod.filterIrregularHosts(hosts) {
				actual[host.Hostname] = host.Irregularity
			}
			want := map[string]string{
				"healthy-host":   IrregularityHealthy,
				"residual-host":  IrregularityResidualWorkflow,
				"unhandled-host": IrregularityNotPickedUp,
			}
			if tc.wantNoWorkflow {
				want["missing-workflow-host"] = IrregularityNoWorkflow
			}
			if len(actual) != len(want) {
				t.Fatalf("irregular hosts = %v, want %v", actual, want)
			}
			for hostname, irregularity := range want {
				if actual[hostname] != irregularity {
					t.Errorf("irregularity for %s = %q, want %q", hostname, actual[hostname], irregularity)
				}
			}
		})
	}
}

func TestInsights_SkipNoWorkflowClearsMetricsWithoutSlurm(t *testing.T) {
	mod, reader, _ := newInsightsMetricsTest(t)
	if err := mod.historyModule.Insert(t.Context(), &history.NodeHistory{
		Hostname:   "missing-workflow-host",
		ClusterID:  "test-cluster",
		WorkflowID: "workflow-missing-host",
		EventType:  history.ENTERED_BREAKFIX,
		OccurredAt: time.Now().Add(-4 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	checkSkipNoWorkflowClearsMetrics(t.Context(), t, mod, reader, nil, nil)
}

func TestInsights_SkipNoWorkflowClearsMetricsWithSlurm(t *testing.T) {
	const (
		host       = "missing-workflow-host"
		workflowID = "workflow-missing-host"
		tenantID   = "tenant-a"
	)
	tenantUUID := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenantID)
	mod, reader, pool := newInsightsMetricsTest(t)
	var err error
	mod.slurmModule, err = slurm.NewModule(
		&slurm.ModuleConfig{SyncInterval: "1m", BreakfixBatchSize: 1, ScontrolNodeTag: "slurm"},
		worker.NewMockWorker(), nil, nil, nil, pool, mod.historyModule, mod.metricsModule,
		&command.Module{}, &noderegistry.Module{}, nil, &ssh.Module{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := mod.historyModule.Insert(ctx, &history.NodeHistory{
		Hostname:   host,
		WorkflowID: workflowID,
		EventType:  history.ENTERED_BREAKFIX,
	}); err != nil {
		t.Fatal(err)
	}

	// The history-only host joins Slurm after the first read. Only the next
	// determination should publish gauges for it.
	mod.hostSummaries = &fakeInventoryModule{onHostSummaries: func() {
		if err := slurm.SetSlurmDB(ctx, pool, slurm.SlurmDBRowsContent{
			NodeRows: []slurm.NodeRowContent{{
				NodeID:        host,
				ScontrolState: []string{"IDLE"},
				LastBusyAt:    time.Now().Add(-time.Hour),
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}}
	if _, err := mod.activityHostDetermination(ctx, hostDeterminationInputArgs{}); err != nil {
		t.Fatal(err)
	}
	data := collectMetrics(t, reader)
	names := []string{MetricDeterminationHosts, MetricDeterminationOfflineDuration}
	for _, name := range names {
		if points := gaugePoints[int64](t, data, name); len(points) != 0 {
			t.Errorf("%s published %d points for an empty Slurm snapshot", name, len(points))
		}
	}

	mod.hostSummaries = nil
	if _, err := mod.activityHostDetermination(ctx, hostDeterminationInputArgs{}); err != nil {
		t.Fatal(err)
	}
	data = collectMetrics(t, reader)
	for _, name := range names {
		healthy := map[string]int64{}
		for _, point := range gaugePoints[int64](t, data, name) {
			if got, _ := point.Attributes.Value("tenant"); got.AsString() != tenantID {
				t.Fatalf("%s tenant = %q, want %q", name, got.AsString(), tenantID)
			}
			d, _ := point.Attributes.Value("determination")
			if d.AsString() == DeterminationHealthy {
				sub, _ := point.Attributes.Value("subdetermination")
				healthy[sub.AsString()] = point.Value
			}
		}
		if value, ok := healthy["UTILIZED"]; !ok || value != 0 {
			t.Errorf("%s HEALTHY/UTILIZED = %d (present=%v), want zero", name, value, ok)
		}
		if name == MetricDeterminationHosts && healthy["UNUTILIZED"] != 1 {
			t.Errorf("%s HEALTHY/UNUTILIZED = %d, want 1", name, healthy["UNUTILIZED"])
		}
		if name == MetricDeterminationOfflineDuration && healthy["UNUTILIZED"] <= 0 {
			t.Errorf("%s HEALTHY/UNUTILIZED = %d, want a positive duration", name, healthy["UNUTILIZED"])
		}
	}

	running := workflowExecutionForTenant(workflowID, tenantUUID.String())
	checkSkipNoWorkflowClearsMetrics(ctx, t, mod, reader, running, func() {
		// A second read after ListWorkflow would miss the host and leave its old count.
		result, err := pool.Exec(ctx, `DELETE FROM slurm_nodes WHERE tenant_uuid = @tenant_uuid AND node_id = @node_id`,
			pgx.NamedArgs{"tenant_uuid": tenantUUID, "node_id": host})
		if err != nil || result.RowsAffected() != 1 {
			t.Fatalf("delete history host: affected %d rows, err = %v", result.RowsAffected(), err)
		}
	})
}

func checkSkipNoWorkflowClearsMetrics(ctx context.Context, t *testing.T, mod *Module, reader *sdkmetric.ManualReader, running *workflowpb.WorkflowExecutionInfo, duringSuppression func()) {
	t.Helper()
	mod.cfg = &ModuleConfig{}
	wantTenant := tenantcontext.TenantIDFromActivityContext(ctx)
	temporalClient := &fakeIrregularHostsTemporalClient{responses: []*workflowservice.ListWorkflowExecutionsResponse{{}, {}, {}}}
	ctx = temporalutil.WithClient(ctx, temporalClient)
	runAndCheckNoWorkflow := func(want int64) float64 {
		t.Helper()
		if _, err := mod.activityIrregularHosts(ctx, irregularHostsInputArgs{}); err != nil {
			t.Fatal(err)
		}
		data := collectMetrics(t, reader)
		var counts, timestamps int
		var timestamp float64
		for _, point := range gaugePoints[int64](t, data, MetricIrregularHosts) {
			category, _ := point.Attributes.Value("irregularity")
			if category.AsString() == IrregularityNoWorkflow {
				counts++
				if got, ok := point.Attributes.Value("tenant"); !ok || got.AsString() != wantTenant {
					t.Errorf("NO_WORKFLOW count tenant = %q (present=%v), want %q", got.AsString(), ok, wantTenant)
				}
				if point.Value != want {
					t.Errorf("NO_WORKFLOW count = %d, want %d", point.Value, want)
				}
			} else if point.Value != 0 {
				t.Errorf("%s count = %d, want 0", category.AsString(), point.Value)
			}
		}
		for _, point := range gaugePoints[float64](t, data, MetricIrregularHosts+telemetry.TimestampMetricSuffix) {
			category, _ := point.Attributes.Value("irregularity")
			if category.AsString() == IrregularityNoWorkflow {
				timestamps++
				if got, ok := point.Attributes.Value("tenant"); !ok || got.AsString() != wantTenant {
					t.Errorf("NO_WORKFLOW timestamp tenant = %q (present=%v), want %q", got.AsString(), ok, wantTenant)
				}
				timestamp = point.Value
			}
		}
		if counts != 1 || timestamps != 1 || timestamp <= 0 {
			t.Fatalf("NO_WORKFLOW counts = %d, timestamps = %d (value %v), want one count and one positive timestamp", counts, timestamps, timestamp)
		}
		return timestamp
	}
	if running != nil {
		// Even when no hosts are irregular, Slurm's snapshot must publish a zero.
		quiet := &workflowservice.ListWorkflowExecutionsResponse{Executions: []*workflowpb.WorkflowExecutionInfo{running}}
		temporalClient.responses = append([]*workflowservice.ListWorkflowExecutionsResponse{quiet}, temporalClient.responses...)
		runAndCheckNoWorkflow(0)
	}
	before := runAndCheckNoWorkflow(1)
	mod.cfg.SkipNoWorkflow = true
	temporalClient.onNextListWorkflow = duringSuppression
	after := runAndCheckNoWorkflow(0)
	if temporalClient.onNextListWorkflow != nil {
		t.Fatal("history host did not leave Slurm during ListWorkflow")
	}
	if after <= before {
		t.Errorf("NO_WORKFLOW timestamp = %v, want greater than %v", after, before)
	}
	hosts, err := mod.IrregularHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 0 {
		t.Errorf("reported hosts = %v, want none", hosts)
	}
}

func TestInsights_IrregularHostsScopesOpenWorkflowsToTenant(t *testing.T) {
	const (
		selectedTenantUUID    = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		otherTenantUUID       = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
		otherTenantWorkflowID = "workflow-residual-host-other-tenant"
		visibleWorkflowID     = "workflow-residual-host-visible-tenant"
	)

	openWorkflowQuery := fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = %d", core.ScriptWorkflowName, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	selectedTenantExecution := workflowExecutionForTenant(visibleWorkflowID, selectedTenantUUID)
	selectedTenantQuery := openWorkflowQuery + " AND " + core.SearchAttributeTenantUUID + ` = "` + selectedTenantUUID + `"`
	testCases := []struct {
		name                     string
		tenantUUID               string
		useHTTPTenantContext     bool
		visibleWorkflowExecution *workflowpb.WorkflowExecutionInfo
		wantQuery                string
	}{
		{
			name:                     "Temporal activity tenant",
			tenantUUID:               selectedTenantUUID,
			visibleWorkflowExecution: selectedTenantExecution,
			wantQuery:                selectedTenantQuery,
		},
		{
			name:                     "HTTP tenant",
			tenantUUID:               selectedTenantUUID,
			useHTTPTenantContext:     true,
			visibleWorkflowExecution: selectedTenantExecution,
			wantQuery:                selectedTenantQuery,
		},
		{
			name: "default tenant accepts legacy workflow",
			visibleWorkflowExecution: &workflowpb.WorkflowExecutionInfo{
				Execution: &commonpb.WorkflowExecution{WorkflowId: visibleWorkflowID},
			},
			wantQuery: openWorkflowQuery,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			temporalClient := &fakeIrregularHostsTemporalClient{responses: []*workflowservice.ListWorkflowExecutionsResponse{
				{
					Executions:    []*workflowpb.WorkflowExecutionInfo{workflowExecutionForTenant(otherTenantWorkflowID, otherTenantUUID)},
					NextPageToken: []byte("page-2"),
				},
				{
					Executions: []*workflowpb.WorkflowExecutionInfo{tc.visibleWorkflowExecution},
				},
			}}
			ctx := t.Context()
			if tc.useHTTPTenantContext {
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{
					SelectedTenants: []uuid.UUID{uuid.MustParse(tc.tenantUUID)},
				})
			} else if tc.tenantUUID != "" {
				ctx = tenantcontext.WithTenantUUIDInContext(ctx, tc.tenantUUID)
			}
			ctx = temporalutil.WithClient(ctx, temporalClient)

			now := time.Now()
			recentBreakfixes := map[int][]*history.NodeHistory{
				1: {
					{
						OccurredAt: now,
						Hostname:   "broken-host",
						EventType:  history.ENTERED_BREAKFIX,
						WorkflowID: otherTenantWorkflowID,
					},
				},
				2: {
					{
						OccurredAt: now.Add(-time.Minute),
						Hostname:   "residual-host",
						EventType:  history.ENTERED_BREAKFIX,
					},
					{
						OccurredAt: now,
						Hostname:   "residual-host",
						EventType:  history.EXITED_BREAKFIX,
					},
				},
			}
			nodes := []*slurm.Node{{NodeID: "residual-host"}}

			mod := &Module{logger: slogt.New(t)}
			irregularities := mod.checkAllHostsForIrregularities(ctx, nodes, recentBreakfixes, nil)
			want := []struct {
				hostname     string
				irregularity string
				path         string
				detail       string
			}{
				{
					hostname:     "broken-host",
					irregularity: "NO_WORKFLOW",
					path:         "irregular.broken.NO_WORKFLOW.temporal_not_running",
					detail:       otherTenantWorkflowID,
				},
				{
					hostname:     "residual-host",
					irregularity: "RESIDUAL_WORKFLOW",
					path:         "irregular.not_broken.RESIDUAL_WORKFLOW.open_temporal",
					detail:       visibleWorkflowID,
				},
			}
			if len(irregularities) != len(want) {
				t.Fatalf("irregular hosts = %+v, want %d tenant-scoped classifications", irregularities, len(want))
			}
			irregularitiesByHostname := make(map[string]*IrregularHost, len(irregularities))
			for _, irregularity := range irregularities {
				irregularitiesByHostname[irregularity.Hostname] = irregularity
			}
			for _, expected := range want {
				actual := irregularitiesByHostname[expected.hostname]
				if actual == nil {
					t.Errorf("irregular host %q is missing from %+v", expected.hostname, irregularities)
					continue
				}
				if actual.Irregularity != expected.irregularity || actual.ClassificationPath != expected.path || actual.ClassificationDetail != expected.detail {
					t.Errorf("irregular host %q = %+v, want irregularity/path/detail %q/%q/%q", expected.hostname, actual, expected.irregularity, expected.path, expected.detail)
				}
			}

			if len(temporalClient.requests) != 2 {
				t.Fatalf("ListWorkflow call count = %d, want 2", len(temporalClient.requests))
			}
			for _, request := range temporalClient.requests {
				if request.Query != tc.wantQuery {
					t.Errorf("ListWorkflow query = %q, want %q", request.Query, tc.wantQuery)
				}
			}
			if string(temporalClient.requests[1].NextPageToken) != "page-2" {
				t.Errorf("second ListWorkflow page token = %q, want page-2", temporalClient.requests[1].NextPageToken)
			}
		})
	}
}

func TestInsights_IrregularHostsSuppressesWorkflowIrregularitiesAfterLaterPageFailure(t *testing.T) {
	const (
		tenantUUID         = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		brokenWorkflowID   = "workflow-broken-host"
		residualWorkflowID = "workflow-residual-host"
	)

	temporalClient := &fakeIrregularHostsTemporalClient{
		responses: []*workflowservice.ListWorkflowExecutionsResponse{{
			Executions:    []*workflowpb.WorkflowExecutionInfo{workflowExecutionForTenant(residualWorkflowID, tenantUUID)},
			NextPageToken: []byte("page-2"),
		}},
		err: errors.New("visibility unavailable"),
	}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	ctx = temporalutil.WithClient(ctx, temporalClient)

	now := time.Now()
	recentBreakfixes := map[int][]*history.NodeHistory{
		1: {
			{
				OccurredAt: now,
				Hostname:   "broken-host",
				EventType:  history.ENTERED_BREAKFIX,
				WorkflowID: brokenWorkflowID,
			},
		},
		2: {
			{
				OccurredAt: now.Add(-time.Minute),
				Hostname:   "residual-host",
				EventType:  history.ENTERED_BREAKFIX,
				WorkflowID: residualWorkflowID,
			},
			{
				OccurredAt: now,
				Hostname:   "residual-host",
				EventType:  history.EXITED_BREAKFIX,
				WorkflowID: residualWorkflowID,
			},
		},
	}

	mod := &Module{logger: slogt.New(t)}
	irregularities := mod.checkAllHostsForIrregularities(ctx, []*slurm.Node{{NodeID: "residual-host"}}, recentBreakfixes, nil)
	for _, irregularity := range irregularities {
		if irregularity.Irregularity == "NO_WORKFLOW" || irregularity.Irregularity == "RESIDUAL_WORKFLOW" {
			t.Fatalf("workflow irregularity after later-page visibility failure = %+v, want none", irregularity)
		}
	}
	if len(temporalClient.requests) != 2 {
		t.Fatalf("ListWorkflow call count = %d, want 2", len(temporalClient.requests))
	}
	if string(temporalClient.requests[1].NextPageToken) != "page-2" {
		t.Fatalf("second ListWorkflow page token = %q, want page-2", temporalClient.requests[1].NextPageToken)
	}
}

func TestInsights_IsDown(t *testing.T) {
	tc := map[string]bool{
		"ALLOCATED": false,
		"MIXED":     false,

		"IDLE":             false,
		"IDLE MAINTENANCE": true,
		"IDLE DRAIN":       true,
		"IDLE INVALID_REG": true,

		"DOWN":             true,
		"DOWN DRAIN":       true,
		"DOWN INVALID_REG": true,

		"ERROR":   true,
		"UNKNOWN": true,
		"FUTURE":  true,

		"DOES_NOT_EXIST": false,
	}

	for states, res := range tc {
		var node slurm.Node
		node.ScontrolState = strings.Split(states, " ")
		if isDown(&node) != res {
			t.Fatalf("expected %v for test case %v", res, states)
		}
	}
}

func TestInsights_ClusterSpecificAllowedTags(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	timePoint := func(i int) time.Time {
		return now.Add(time.Hour * time.Duration(i))
	}

	urs, err := ParseRuleset([]string{
		`partition   !~ ^batch$ => NOT_GPU`,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Configure the module with allowed tags
	cfg := &ModuleConfig{
		AllowedSlurmReasonTags: []string{"A", "AUTO", "FIELD", "HC", "J", "RETEST"},
	}

	mod := &Module{
		urs: urs,
		cfg: cfg,
	}

	// Test nodes with various tags
	// NEW REQUIREMENT: Nodes should only be marked as NOT_PICKED_UP if they have:
	// 1. No tags at all, OR
	// 2. ONLY allowed tags (tags that break/fix automation can pick up)
	nodes := []*slurm.Node{
		// Node with [PROBE] tag - NOT in allowed tags, so should NOT be marked as NOT_PICKED_UP
		{
			ClusterID:          "192.0.2.10",
			NodeID:             "pool0-00819",
			ScontrolState:      []string{"IDLE", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "[PROBE]: HPL failed",
			LastBusyAt:         timePoint(-4), // 4 hours ago (> 3 hour threshold)
			ReasonChangedAt:    timePoint(-4),
		},
		// Node with [A] tag (allowed) - SHOULD be marked as NOT_PICKED_UP
		{
			ClusterID:          "192.0.2.10",
			NodeID:             "pool0-00076",
			ScontrolState:      []string{"IDLE", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "[A] In automation",
			LastBusyAt:         timePoint(-4),
			ReasonChangedAt:    timePoint(-4),
		},
		// Node with [J] tag (allowed) - SHOULD be marked as NOT_PICKED_UP
		{
			ClusterID:          "192.0.2.10",
			NodeID:             "pool0-00075",
			ScontrolState:      []string{"IDLE", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "[J] PROV-1234",
			LastBusyAt:         timePoint(-4),
			ReasonChangedAt:    timePoint(-4),
		},
		// Node with no tags - SHOULD be marked as NOT_PICKED_UP
		{
			ClusterID:          "192.0.2.10",
			NodeID:             "pool0-00077",
			ScontrolState:      []string{"IDLE", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "Node failed healthcheck",
			LastBusyAt:         timePoint(-4),
			ReasonChangedAt:    timePoint(-4),
		},
		// Node with [FIELD] tag (allowed in this config) - SHOULD be marked as NOT_PICKED_UP
		{
			ClusterID:          "192.0.2.10",
			NodeID:             "pool0-00078",
			ScontrolState:      []string{"IDLE", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "[FIELD] Field test failure",
			LastBusyAt:         timePoint(-4),
			ReasonChangedAt:    timePoint(-4),
		},
		// Node with mixed tags [A][M] - should NOT be marked as NOT_PICKED_UP (has disallowed tag)
		{
			ClusterID:          "192.0.2.10",
			NodeID:             "pool0-00079",
			ScontrolState:      []string{"IDLE", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "[A][M] In automation and maintenance",
			LastBusyAt:         timePoint(-4),
			ReasonChangedAt:    timePoint(-4),
		},
	}

	history := map[int][]*history.NodeHistory{} // No history for these nodes

	// All test nodes are IDLE+DRAIN, which matches getDrainedNodes (has DRAIN, no excluded states)
	drainedNodes := map[string]bool{
		"192.0.2.10 pool0-00819": true,
		"192.0.2.10 pool0-00076": true,
		"192.0.2.10 pool0-00075": true,
		"192.0.2.10 pool0-00077": true,
		"192.0.2.10 pool0-00078": true,
		"192.0.2.10 pool0-00079": true,
	}

	irregularities := mod.checkAllHostsForIrregularities(ctx, nodes, history, drainedNodes)

	// Build a map of hostname -> irregularity
	actual := map[string]string{}
	for _, irr := range irregularities {
		actual[irr.Hostname] = irr.Irregularity
	}

	// Expected results
	testCases := []struct {
		hostname               string
		expectedIrregularity   string
		expectedPath           string
		shouldHaveIrregularity bool
		description            string
	}{
		{
			hostname:               "pool0-00819",
			expectedIrregularity:   "",
			shouldHaveIrregularity: false,
			description:            "node with [PROBE] (disallowed) should NOT be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "node-site-001",
			expectedIrregularity:   "",
			shouldHaveIrregularity: false,
			description:            "second-cluster node with [PROBE] (disallowed) should NOT be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "pool0-00076",
			expectedIrregularity:   "NOT_PICKED_UP",
			expectedPath:           "irregular.broken.NOT_PICKED_UP.allowed_slurm_tags",
			shouldHaveIrregularity: true,
			description:            "node with [A] (allowed) SHOULD be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "pool0-00076",
			expectedIrregularity:   "NOT_PICKED_UP",
			expectedPath:           "irregular.broken.NOT_PICKED_UP.allowed_slurm_tags",
			shouldHaveIrregularity: true,
			description:            "Node with [A] (allowed) SHOULD be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "pool0-00075",
			expectedIrregularity:   "NOT_PICKED_UP",
			expectedPath:           "irregular.broken.NOT_PICKED_UP.allowed_slurm_tags",
			shouldHaveIrregularity: true,
			description:            "Node with [J] (allowed) SHOULD be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "pool0-00077",
			expectedIrregularity:   "NOT_PICKED_UP",
			expectedPath:           "irregular.broken.NOT_PICKED_UP.allowed_slurm_tags",
			shouldHaveIrregularity: true,
			description:            "Node with no tags SHOULD be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "pool0-00078",
			expectedIrregularity:   "NOT_PICKED_UP",
			expectedPath:           "irregular.broken.NOT_PICKED_UP.allowed_slurm_tags",
			shouldHaveIrregularity: true,
			description:            "Node with [FIELD] (allowed in config) SHOULD be marked as NOT_PICKED_UP",
		},
		{
			hostname:               "pool0-00079",
			expectedIrregularity:   "",
			shouldHaveIrregularity: false,
			description:            "Node with [A][M] (has disallowed tag) should NOT be marked as NOT_PICKED_UP",
		},
	}

	// Build a map of hostname -> classification path
	actualPaths := map[string]string{}
	for _, irr := range irregularities {
		actualPaths[irr.Hostname] = irr.ClassificationPath
	}

	for _, tc := range testCases {
		irregularity := actual[tc.hostname]
		if tc.shouldHaveIrregularity {
			if irregularity != tc.expectedIrregularity {
				t.Errorf("%s: expected irregularity '%s', got '%s'", tc.description, tc.expectedIrregularity, irregularity)
			}
			if tc.expectedPath != "" && actualPaths[tc.hostname] != tc.expectedPath {
				t.Errorf("%s: expected classification path %q, got %q", tc.description, tc.expectedPath, actualPaths[tc.hostname])
			}
		} else {
			if irregularity != "" {
				t.Errorf("%s: expected no irregularity, got '%s'", tc.description, irregularity)
			}
		}
	}
}

// TestInsights_DrainedNodesFallback verifies that:
//   - When drainedNodes is nil, the NOT_PICKED_UP check falls back to isDown() (backward compat).
//   - When drainedNodes is non-nil, states that isDown() considers "down" but the SQL excludes
//     (UNKNOWN, ERROR-only) are correctly NOT flagged.
func TestInsights_DrainedNodesFallback(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	timePoint := func(i int) time.Time {
		return now.Add(time.Minute * time.Duration(i))
	}
	urs, err := ParseRuleset([]string{
		`partition !~ ^batch$ => NOT_GPU`,
	})
	if err != nil {
		t.Fatal(err)
	}
	mod := &Module{urs: urs}

	nodes := []*slurm.Node{
		{
			ClusterID:          "cluster-001",
			NodeID:             "unknown-node",
			ScontrolState:      []string{"UNKNOWN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "Not responding",
			LastBusyAt:         timePoint(-4 * 60),
		},
		{
			ClusterID:          "cluster-001",
			NodeID:             "error-node",
			ScontrolState:      []string{"ERROR"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "Hardware error",
			LastBusyAt:         timePoint(-4 * 60),
		},
		{
			ClusterID:          "cluster-001",
			NodeID:             "down-drain-node",
			ScontrolState:      []string{"DOWN", "DRAIN"},
			ActiveReservations: []string{},
			Partitions:         []string{"batch"},
			Reason:             "failure",
			LastBusyAt:         timePoint(-4 * 60),
		},
	}
	emptyHistory := map[int][]*history.NodeHistory{}

	t.Run("nil drainedNodes falls back to isDown", func(t *testing.T) {
		irregularities := mod.checkAllHostsForIrregularities(ctx, nodes, emptyHistory, nil)
		actual := map[string]string{}
		for _, irr := range irregularities {
			actual[irr.Hostname] = irr.Irregularity
		}
		if actual["unknown-node"] != "NOT_PICKED_UP" {
			t.Errorf("UNKNOWN node: expected NOT_PICKED_UP with nil fallback, got %q", actual["unknown-node"])
		}
		if actual["error-node"] != "NOT_PICKED_UP" {
			t.Errorf("ERROR node: expected NOT_PICKED_UP with nil fallback, got %q", actual["error-node"])
		}
		if actual["down-drain-node"] != "NOT_PICKED_UP" {
			t.Errorf("DOWN+DRAIN node: expected NOT_PICKED_UP with nil fallback, got %q", actual["down-drain-node"])
		}
	})

	t.Run("non-nil drainedNodes excludes UNKNOWN and ERROR-only", func(t *testing.T) {
		drainedNodes := map[string]bool{
			"cluster-001 down-drain-node": true,
		}
		irregularities := mod.checkAllHostsForIrregularities(ctx, nodes, emptyHistory, drainedNodes)
		actual := map[string]string{}
		for _, irr := range irregularities {
			actual[irr.Hostname] = irr.Irregularity
		}
		if actual["unknown-node"] != "" {
			t.Errorf("UNKNOWN node: expected no irregularity with drainedNodes, got %q", actual["unknown-node"])
		}
		if actual["error-node"] != "" {
			t.Errorf("ERROR node: expected no irregularity with drainedNodes, got %q", actual["error-node"])
		}
		if actual["down-drain-node"] != "NOT_PICKED_UP" {
			t.Errorf("DOWN+DRAIN node: expected NOT_PICKED_UP, got %q", actual["down-drain-node"])
		}
	})
}
