// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestActivityRecidivismCountExpiresHosts(t *testing.T) {
	mod, reader, _ := newRecidivismCountTest(t, nil)
	ctx := tenantcontext.WithTenantIDInContext(t.Context(), "default")
	now := time.Date(2026, time.January, 3, 12, 0, 0, 0, time.UTC)
	recordRecidivismFailures(t, mod.historyModule, ctx, "older-node", now.Add(-47*time.Hour), "")
	recordRecidivismFailures(t, mod.historyModule, ctx, "newer-node", now.Add(-2*time.Hour), "sensor")

	for _, tc := range []struct {
		name string
		at   time.Time
		want int64
	}{
		{"both qualify", now, 2},
		{"older host expires", now.Add(4 * time.Hour), 1},
		{"all hosts expire", now.Add(49 * time.Hour), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: tc.at}); err != nil {
				t.Fatal(err)
			}
			data := collectMetrics(t, reader)
			assertRecidivousCounts(t, data, map[string]int64{"default": tc.want})
			if tc.want == 2 {
				failures := gaugePoints[int64](t, data, "maestro_recidivious_host_failures")
				got := make(map[string]int64)
				for _, point := range failures {
					hostname, _ := point.Attributes.Value("hostname")
					mode, _ := point.Attributes.Value("mode")
					got[hostname.AsString()+"/"+mode.AsString()] = point.Value
				}
				want := map[string]int64{"older-node/total_failures": 3, "newer-node/sensor": 3}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("legacy failures = %v, want %v", got, want)
				}
			}
		})
	}
}

func TestActivityRecidivismCountMatchesHostnameMap(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hostnames [2]string
		want      int64
	}{
		{"shared hostname", [2]string{"shared-node", "shared-node"}, 1},
		{"distinct hostnames", [2]string{"older-node", "newer-node"}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mod, reader, _ := newRecidivismCountTest(t, &recidivism.ModuleConfig{
				TimeWindow: "48h", RepeatFailures: 3, SameClassFailureThreshold: 2, StableIDField: "serial",
			})
			ctx := tenantcontext.WithTenantIDInContext(t.Context(), "default")
			now := time.Date(2026, time.January, 3, 12, 0, 0, 0, time.UTC)
			for _, host := range []struct {
				hostname string
				serial   string
				at       time.Time
				failures int
			}{
				{tc.hostnames[0], "older-serial", now.Add(-47 * time.Hour), 3},
				{tc.hostnames[1], "newer-serial", now.Add(-2 * time.Hour), 3},
				{tc.hostnames[0], "unqualified-serial", now.Add(-time.Hour), 1},
			} {
				for i := range host.failures {
					at := host.at.Add(time.Duration(i) * time.Minute)
					if err := mod.historyModule.Insert(ctx, &history.NodeHistory{
						Hostname: host.hostname, EventType: history.ENTERED_BREAKFIX, CreatedAt: at, OccurredAt: at,
						Tags: map[string]string{"serial": host.serial, "triage_class": "sensor"},
					}); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, evaluation := range []struct {
				at   time.Time
				want int64
			}{
				{now, tc.want},
				{now.Add(4 * time.Hour), 1},
				{now.Add(49 * time.Hour), 0},
			} {
				if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: evaluation.at}); err != nil {
					t.Fatal(err)
				}
				assertRecidivousCounts(t, collectMetrics(t, reader), map[string]int64{"default": evaluation.want})
			}
		})
	}
}

func TestActivityRecidivismCountInitiallyEmpty(t *testing.T) {
	mod, reader, _ := newRecidivismCountTest(t, nil)
	ctx := tenantcontext.WithTenantIDInContext(t.Context(), "default")
	if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	assertRecidivousCounts(t, collectMetrics(t, reader), map[string]int64{"default": 0})
}

func TestActivityRecidivismCountQueryFailurePreservesMetrics(t *testing.T) {
	mod, reader, pool := newRecidivismCountTest(t, nil)
	ctx := tenantcontext.WithTenantIDInContext(t.Context(), "default")
	now := time.Now()
	recordRecidivismFailures(t, mod.historyModule, ctx, "example-node", now.Add(-time.Hour), "")
	if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: now}); err != nil {
		t.Fatal(err)
	}
	before := assertRecidivousCounts(t, collectMetrics(t, reader), map[string]int64{"default": 1})
	pool.Close()
	if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: now.Add(49 * time.Hour)}); err == nil {
		t.Fatal("expected history query error")
	}
	after := assertRecidivousCounts(t, collectMetrics(t, reader), map[string]int64{"default": 1})
	if !reflect.DeepEqual(after, before) {
		t.Errorf("failed query refreshed timestamps: got %v, want %v", after, before)
	}
}

func TestActivityRecidivismCountDisabled(t *testing.T) {
	for name, previouslyPublished := range map[string]bool{"no previous count": false, "preserve previous count": true} {
		t.Run(name, func(t *testing.T) {
			mod, reader, _ := newRecidivismCountTest(t, nil)
			ctx := tenantcontext.WithTenantIDInContext(t.Context(), "default")
			now := time.Now()
			want := map[string]int64{}
			if previouslyPublished {
				recordRecidivismFailures(t, mod.historyModule, ctx, "example-node", now.Add(-time.Hour), "")
				if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: now}); err != nil {
					t.Fatal(err)
				}
				want["default"] = 1
			}
			before := assertRecidivousCounts(t, collectMetrics(t, reader), want)
			mod.recidivismModule = nil
			if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: now.Add(49 * time.Hour)}); err != nil {
				t.Fatal(err)
			}
			after := assertRecidivousCounts(t, collectMetrics(t, reader), want)
			if !reflect.DeepEqual(after, before) {
				t.Errorf("disabled module refreshed timestamps: got %v, want %v", after, before)
			}
		})
	}
}

func TestActivityRecidivismCountSeparatesTenants(t *testing.T) {
	mod, reader, _ := newRecidivismCountTest(t, nil)
	ctxA := tenantcontext.WithTenantIDInContext(t.Context(), "tenant-a")
	ctxA = tenantcontext.WithTenantUUIDInContext(ctxA, "00000000-0000-0000-0000-000000000002")
	ctxB := tenantcontext.WithTenantIDInContext(t.Context(), "tenant-b")
	ctxB = tenantcontext.WithTenantUUIDInContext(ctxB, "00000000-0000-0000-0000-000000000003")
	now := time.Now()
	recordRecidivismFailures(t, mod.historyModule, ctxA, "example-node", now.Add(-time.Hour), "")
	for _, ctx := range []context.Context{ctxA, ctxB} {
		if _, err := mod.activityRecidivism(ctx, recidivismInputArgs{Now: now}); err != nil {
			t.Fatal(err)
		}
	}
	assertRecidivousCounts(t, collectMetrics(t, reader), map[string]int64{"tenant-a": 1, "tenant-b": 0})
}

func TestActivityRecidivismCountPublicationError(t *testing.T) {
	mod, _, _ := newRecidivismCountTest(t, nil)
	wantErr := errors.New("gauge registration failed")
	provider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	mod.metricsModule = metrics.NewModule(worker.NewMockWorker(), recidivismErrorProvider{provider, wantErr}, "test-datacenter", slogt.New(t))
	mod.defineMetrics()
	_, err := mod.activityRecidivism(t.Context(), recidivismInputArgs{Now: time.Now()})
	if !errors.Is(err, wantErr) {
		t.Fatalf("activity error = %v, want %v", err, wantErr)
	}
}

func newRecidivismCountTest(t *testing.T, config *recidivism.ModuleConfig) (*Module, *sdkmetric.ManualReader, *pgxpool.Pool) {
	t.Helper()
	mod, reader, pool := newInsightsMetricsTest(t)
	if config == nil {
		config = &recidivism.ModuleConfig{TimeWindow: "48h", RepeatFailures: 3, SameClassFailureThreshold: 2}
	}
	recidivismModule, err := recidivism.NewModule(config, mod.historyModule, nil, nil, "test-datacenter", worker.NewMockWorker(), mod.logger)
	if err != nil {
		t.Fatal(err)
	}
	mod.recidivismModule = recidivismModule
	return mod, reader, pool
}

func newInsightsMetricsTest(t *testing.T) (*Module, *sdkmetric.ManualReader, *pgxpool.Pool) {
	t.Helper()
	pool := dbtest.NewMaestroTestDB(t)
	logger := slogt.New(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatal(err)
	}
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	mod := &Module{
		historyModule: historyModule,
		metricsModule: metrics.NewModule(worker.NewMockWorker(), provider, "test-datacenter", logger),
		logger:        logger,
	}
	mod.defineMetrics()
	return mod, reader, pool
}

func recordRecidivismFailures(t *testing.T, mod *history.Module, ctx context.Context, hostname string, at time.Time, class string) {
	t.Helper()
	for i := range 3 {
		eventTime := at.Add(time.Duration(i) * time.Minute)
		if err := mod.Insert(ctx, &history.NodeHistory{
			Hostname: hostname, EventType: history.ENTERED_BREAKFIX, CreatedAt: eventTime, OccurredAt: eventTime,
			Tags: map[string]string{"triage_class": class},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func collectMetrics(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	return data
}

func gaugePoints[N int64 | float64](t *testing.T, data metricdata.ResourceMetrics, name string) []metricdata.DataPoint[N] {
	t.Helper()
	for _, scope := range data.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name == name {
				gauge, ok := metric.Data.(metricdata.Gauge[N])
				if !ok {
					t.Fatalf("%s is %T, want a gauge", name, metric.Data)
				}
				return gauge.DataPoints
			}
		}
	}
	return nil
}

func assertRecidivousCounts(t *testing.T, data metricdata.ResourceMetrics, want map[string]int64) map[string]float64 {
	t.Helper()
	counts := gaugePoints[int64](t, data, "maestro_recidivous_hosts")
	updated := gaugePoints[float64](t, data, "maestro_recidivous_hosts_last_updated_timestamp")
	if len(counts) != len(want) || len(updated) != len(want) {
		t.Fatalf("count series = %d, timestamp series = %d, want %d each", len(counts), len(updated), len(want))
	}
	checkAttributes := func(attrs attribute.Set) string {
		t.Helper()
		tenant, _ := attrs.Value("tenant")
		expected := attribute.NewSet(attribute.String("tenant", tenant.AsString()), attribute.String("datacenter_name", "test-datacenter"))
		if !attrs.Equals(&expected) {
			t.Errorf("attributes = %v, want %v", attrs.ToSlice(), expected.ToSlice())
		}
		return tenant.AsString()
	}
	got := make(map[string]int64)
	for _, point := range counts {
		got[checkAttributes(point.Attributes)] = point.Value
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("counts = %v, want %v", got, want)
	}
	timestamps := make(map[string]float64)
	for _, point := range updated {
		tenant := checkAttributes(point.Attributes)
		if _, ok := want[tenant]; !ok || point.Value <= 0 {
			t.Errorf("unexpected timestamp: tenant=%q value=%v", tenant, point.Value)
		}
		timestamps[tenant] = point.Value
	}
	return timestamps
}

type recidivismErrorProvider struct {
	metric.MeterProvider
	err error
}

func (p recidivismErrorProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return recidivismErrorMeter{p.MeterProvider.Meter(name, opts...), p.err}
}

type recidivismErrorMeter struct {
	metric.Meter
	err error
}

func (m recidivismErrorMeter) Int64Gauge(name string, opts ...metric.Int64GaugeOption) (metric.Int64Gauge, error) {
	if name == "maestro_recidivous_hosts" {
		return nil, m.err
	}
	return m.Meter.Int64Gauge(name, opts...)
}
