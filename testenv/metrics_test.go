// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestMetricsHandlerAcrossApplicationClients(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	postgres, configErr := dbtest.PostgresConfig(true)
	if configErr != nil {
		t.Fatal(configErr)
	}
	services, servicesErr := NewServices(ctx, slogt.New(t), ServicesConfig{TestName: t.Name(), PostgreSQL: postgres})
	if services != nil {
		t.Cleanup(func() {
			if err := services.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	if servicesErr != nil {
		t.Fatal(servicesErr)
	}
	for _, mode := range []string{"owned-server", "borrowed-server", "first-application", "replacement-application"} {
		t.Run(mode, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				if err := provider.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			})
			cfg := Config{
				TestName: t.Name(), MockDB: true,
				MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{Meter: provider.Meter("testenv")}),
				SetupEnvBeforeWorkerStartHook: func(env *Environment) error {
					env.TemporalWorker.RegisterActivity("observe", func(ctx context.Context) (string, error) {
						activity.GetMetricsHandler(ctx).Counter("observed_activity").Inc(1)
						return tenantcontext.TenantIDFromActivityContext(ctx), nil
					})
					env.TemporalWorker.RegisterWorkflow("observe", func(ctx workflow.Context) (string, error) {
						workflow.GetMetricsHandler(ctx).Counter("observed_workflow").Inc(1)
						ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
						var tenant string
						executeErr := workflow.ExecuteActivity(ctx, "observe").Get(ctx, &tenant)
						return tenant, executeErr
					})
					return nil
				},
			}
			if mode == "borrowed-server" {
				cfg.TemporalServer = services.server
			}
			if mode == "first-application" || mode == "replacement-application" {
				cfg.Services, cfg.MockDB = services, false
			}
			env, startErr := New(ctx, slogt.New(t), cfg)
			if env != nil {
				t.Cleanup(func() {
					if err := env.Close(); err != nil {
						t.Error(err)
					}
				})
			}
			if startErr != nil {
				t.Fatal(startErr)
			}
			runCtx := tenantcontext.WithTenantIDInContext(ctx, "metrics-tenant")
			run, runErr := env.TemporalService.GetClient().ExecuteWorkflow(runCtx, client.StartWorkflowOptions{TaskQueue: env.TemporalWorker.TaskQueue()}, "observe")
			if runErr != nil {
				t.Fatal(runErr)
			}
			var tenant string
			if err := run.Get(ctx, &tenant); err != nil || tenant != "metrics-tenant" {
				t.Fatalf("tenant=%q, error=%v", tenant, err)
			}
			var data metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &data); err != nil {
				t.Fatal(err)
			}
			counts := map[string]int64{}
			for _, scope := range data.ScopeMetrics {
				for _, metric := range scope.Metrics {
					if metric.Name != "observed_workflow" && metric.Name != "observed_activity" {
						continue
					}
					sum, ok := metric.Data.(metricdata.Sum[int64])
					if !ok {
						t.Fatalf("%s has unexpected data %T", metric.Name, metric.Data)
					}
					for _, point := range sum.DataPoints {
						label, ok := point.Attributes.Value("tenant")
						if !ok || label.AsString() != "metrics-tenant" {
							t.Fatalf("%s lost tenant: %v", metric.Name, point.Attributes)
						}
						counts[metric.Name] += point.Value
					}
				}
			}
			if counts["observed_workflow"] != 1 || counts["observed_activity"] != 1 {
				t.Fatalf("metrics = %v, want one workflow and activity", counts)
			}
		})
	}
}
