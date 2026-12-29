// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestTracingAcrossApplicationClients(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	postgres, err := dbtest.PostgresConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	services, err := NewServices(ctx, slogt.New(t), ServicesConfig{TestName: t.Name(), PostgreSQL: postgres})
	if services != nil {
		t.Cleanup(func() {
			if closeErr := services.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"owned-server", "borrowed-server", "first-application", "replacement-application"} {
		t.Run(mode, func(t *testing.T) {
			exporter := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			t.Cleanup(func() {
				if err := provider.Shutdown(context.Background()); err != nil {
					t.Error(err)
				}
			})
			tracing, err := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{Tracer: provider.Tracer("testenv"), SpanStarter: telemetry.TemporalSpanStarter})
			if err != nil {
				t.Fatal(err)
			}
			cfg := Config{
				TestName: t.Name(), MockDB: true, TracingInterceptor: tracing,
				SetupEnvBeforeWorkerStartHook: func(env *Environment) error {
					env.TemporalWorker.RegisterActivity("observe", func(ctx context.Context) (string, error) { return tenantcontext.TenantIDFromActivityContext(ctx), nil })
					env.TemporalWorker.RegisterWorkflow("observe", func(ctx workflow.Context) (string, error) {
						ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
						var tenant string
						activityErr := workflow.ExecuteActivity(ctx, "observe").Get(ctx, &tenant)
						return tenant, activityErr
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
			env, err := New(ctx, slogt.New(t), cfg)
			if env != nil {
				t.Cleanup(func() {
					if closeErr := env.Close(); closeErr != nil {
						t.Error(closeErr)
					}
				})
			}
			if err != nil {
				t.Fatal(err)
			}
			run, err := env.TemporalService.GetClient().ExecuteWorkflow(tenantcontext.WithTenantIDInContext(ctx, "trace-tenant"), client.StartWorkflowOptions{TaskQueue: env.TemporalWorker.TaskQueue()}, "observe")
			if err != nil {
				t.Fatal(err)
			}
			var tenant string
			if err := run.Get(ctx, &tenant); err != nil || tenant != "trace-tenant" {
				t.Fatalf("tenant=%q error=%v", tenant, err)
			}
			if err := env.Close(); err != nil {
				t.Fatal(err)
			}
			if err := provider.ForceFlush(ctx); err != nil {
				t.Fatal(err)
			}
			found := map[string]int{}
			for _, span := range exporter.GetSpans() {
				attrs := map[string]string{}
				for _, a := range span.Attributes {
					attrs[string(a.Key)] = a.Value.AsString()
				}
				if attrs["temporalWorkflowID"] != run.GetID() {
					continue
				}
				if span.Name == "RunWorkflow:observe" || span.Name == "RunActivity:observe" {
					if attrs["temporalRunID"] != run.GetRunID() || !span.SpanContext.TraceID().IsValid() {
						t.Fatalf("unattributed span: %v", span)
					}
					found[span.Name]++
				}
			}
			if found["RunWorkflow:observe"] != 1 || found["RunActivity:observe"] != 1 {
				t.Fatalf("want exactly one native workflow/activity span per execution: %v", found)
			}
		})
	}
}

func TestScriptFunctionTracingExcludesPayloads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tracing, err := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{Tracer: provider.Tracer("testenv"), SpanStarter: telemetry.TemporalSpanStarter})
	if err != nil {
		t.Fatal(err)
	}
	script := `def inner(value):
    return len(value)

def outer(value):
    """Count a synthetic input.

    Args:
        value: string, Input whose contents must stay out of spans.
    Returns:
        int: Input length.
    """
    return inner(value)

register_workflow(outer)
`
	env, err := New(ctx, slogt.New(t), Config{TestName: t.Name(), MockDB: true, TracingInterceptor: tracing, TraceScriptFunctions: true, Scripts: map[string]string{"trace.star": script}})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	run, err := env.StartWorkflow("trace.star", "outer", map[string]any{"value": "synthetic-private-payload"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if runErr := run.Get(ctx, nil); runErr != nil {
		t.Fatal(runErr)
	}
	if err := provider.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, span := range exporter.GetSpans() {
		if !strings.HasPrefix(span.Name, "Starlark:") {
			continue
		}
		names[span.Name] = true
		encoded, err := json.Marshal(span)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(encoded, []byte("synthetic-private-payload")) {
			t.Fatal("script argument leaked into function telemetry")
		}
		if !span.SpanContext.TraceID().IsValid() || span.EndTime.Before(span.StartTime) {
			t.Fatalf("invalid function span: %s", span.Name)
		}
	}
	if !names["Starlark:outer"] || !names["Starlark:inner"] {
		t.Fatalf("missing real nested functions: %v", names)
	}
}

func TestScriptFunctionTracingBalancesRejectedCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tracing, err := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{Tracer: provider.Tracer("testenv"), SpanStarter: telemetry.TemporalSpanStarter})
	if err != nil {
		t.Fatal(err)
	}
	var armed atomic.Bool
	guard := scriptrt.ModuleFunc("Rejection control for trace lifecycle testing.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"arm": scriptrt.MakeStarFn("arm", nil, nil, func(wctx workflow.Context) error {
				temporalutil.EscalateIncident(wctx, errors.New("injected unsafe outcome"))
				armed.Store(true)
				return nil
			}),
		}
	})
	script := `def blocked():
    return "must not run"

def inner():
    guard.arm()
    return blocked()

def outer():
    """Attempt a guarded nested call.

    Returns:
        str: Unreachable when the guard rejects the nested call.
    """
    return inner()

register_workflow(outer)
`
	env, err := New(ctx, slogt.New(t), Config{
		TestName: t.Name(), MockDB: true, TracingInterceptor: tracing, TraceScriptFunctions: true,
		Scripts:           map[string]string{"rejected.star": script},
		AdditionalModules: []scriptrt.ModuleOptions{scriptrt.WithModule("guard", guard)},
	})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	run, err := env.TemporalService.GetClient().ExecuteWorkflow(ctx,
		client.StartWorkflowOptions{TaskQueue: env.TemporalWorker.TaskQueue()}, core.ScriptWorkflowName,
		&core.ScriptWorkflowArgs{ScriptName: "rejected.star", FunctionName: "outer", FunctionArgs: &scriptrt.Args{}, BoundHistory: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "retain claim") || !armed.Load() {
		t.Fatalf("guard was not exercised: armed=%v error=%v", armed.Load(), err)
	}
	if err := provider.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	spans := map[string]tracetest.SpanStub{}
	for _, span := range exporter.GetSpans() {
		if strings.HasPrefix(span.Name, "Starlark:") {
			if _, exists := spans[span.Name]; exists {
				t.Fatalf("duplicate function span: %s", span.Name)
			}
			spans[span.Name] = span
		}
	}
	for _, name := range []string{"Starlark:outer", "Starlark:inner", "Starlark:guard.arm"} {
		if _, ok := spans[name]; !ok {
			t.Fatalf("missing ended span %s: %v", name, spans)
		}
	}
	if _, exists := spans["Starlark:blocked"]; exists {
		t.Fatal("a rejected call exported a function span")
	}
	if spans["Starlark:inner"].Parent.SpanID() != spans["Starlark:outer"].SpanContext.SpanID() {
		t.Fatal("rejected call corrupted the parent span")
	}
}

func TestScriptFunctionTracingSuppressesReplayAfterWorkerRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pg, pgErr := dbtest.PostgresConfig(true)
	if pgErr != nil {
		t.Fatal(pgErr)
	}
	services, servicesErr := NewServices(ctx, slogt.New(t), ServicesConfig{TestName: t.Name(), PostgreSQL: pg})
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
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tracing, tracingErr := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{Tracer: provider.Tracer("restart-tracing"), SpanStarter: telemetry.TemporalSpanStarter})
	if tracingErr != nil {
		t.Fatal(tracingErr)
	}
	gate := scriptrt.ModuleFunc("Pause a script at the restart boundary.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{"wait": scriptrt.MakeStarFn("wait", nil, nil, func(wctx workflow.Context) error {
			if err := workflow.SetQueryHandler(wctx, "tracing-waiting", func() (bool, error) { return true, nil }); err != nil {
				return err
			}
			var release string
			workflow.GetSignalChannel(wctx, "continue").Receive(wctx, &release)
			return nil
		})}
	})
	script := `def before(value):
    return len(value)

def after(value):
    return len(value)

def outer(value):
    """Resume the same recorded script after replacing its traced worker.

    Args:
        value: string, Synthetic input.
    Returns:
        int: Input length.
    """
    before(value)
    gate.wait()
    return after(value)

register_workflow(outer)
`
	start := func(identity string) *Environment {
		env, startErr := New(ctx, slogt.New(t), Config{
			TestName: t.Name(), Services: services, WorkerIdentity: identity,
			TracingInterceptor: tracing, TraceScriptFunctions: true,
			Scripts:           map[string]string{"restart_trace.star": script},
			AdditionalModules: []scriptrt.ModuleOptions{scriptrt.WithModule("gate", gate)},
		})
		if env != nil {
			t.Cleanup(func() {
				if closeErr := env.Close(); closeErr != nil {
					t.Error(closeErr)
				}
			})
		}
		if startErr != nil {
			t.Fatal(startErr)
		}
		return env
	}
	first := start("trace-before-restart")
	run, runErr := first.StartWorkflow("restart_trace.star", "outer", map[string]any{"value": "payload"}, nil)
	if runErr != nil {
		t.Fatal(runErr)
	}
	tc := services.TemporalService.GetClient()
	history := tc.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for {
		event, historyErr := history.Next()
		if historyErr != nil {
			t.Fatal(historyErr)
		}
		if event.GetWorkflowTaskCompletedEventAttributes() == nil {
			continue
		}
		waiting, err := tc.QueryWorkflow(ctx, run.GetID(), run.GetRunID(), "tracing-waiting")
		if err != nil {
			continue
		}
		var ready bool
		if err := waiting.Get(&ready); err != nil {
			t.Fatal(err)
		}
		if ready {
			break
		}
	}
	count := func(name string) int {
		t.Helper()
		if err := provider.ForceFlush(ctx); err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, span := range exporter.GetSpans() {
			if span.Name == name {
				n++
			}
		}
		return n
	}
	if got := count("Starlark:before"); got != 1 {
		t.Fatalf("before restart spans=%d, want 1", got)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	start("trace-after-restart")
	// A query forces the replacement worker to reconstruct the waiting script.
	waiting, err := tc.QueryWorkflow(ctx, run.GetID(), run.GetRunID(), "tracing-waiting")
	if err != nil {
		t.Fatal(err)
	}
	var ready bool
	if err := waiting.Get(&ready); err != nil || !ready {
		t.Fatalf("replacement did not replay waiting script: ready=%v error=%v", ready, err)
	}
	if got := count("Starlark:before"); got != 1 {
		t.Fatalf("replay exported earlier call again: spans=%d", got)
	}
	if got := count("Starlark:after"); got != 0 {
		t.Fatalf("live call ran before signal: spans=%d", got)
	}
	if err := tc.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "continue", "resume"); err != nil {
		t.Fatal(err)
	}
	if err := tc.GetWorkflow(ctx, run.GetID(), run.GetRunID()).Get(ctx, nil); err != nil {
		t.Fatalf("resumed workflow failed: %v", err)
	}
	if got := count("Starlark:before"); got != 1 {
		t.Fatalf("earlier calls were duplicated: spans=%d", got)
	}
	if got := count("Starlark:after"); got != 1 {
		t.Fatalf("next live call spans=%d, want 1", got)
	}
}
