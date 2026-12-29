// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	temporalworker "go.temporal.io/sdk/worker"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/agent"
	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleapi"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleplan"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundlerelease"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smokescripts"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantmanager"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// initialize sets up all the components of the environment
func (env *Environment) initialize(clusterID, datacenterID string) error {
	if env.Config.Services != nil {
		if env.Config.MockDB || env.Config.TemporalServer != nil || env.Config.FastScheduling || env.Config.UseDynamicModuleLoading {
			return fmt.Errorf("persistent services require static modules and cannot combine mock database or application-owned Temporal settings")
		}
		release, err := env.Config.Services.acquire()
		if err != nil {
			return err
		}
		env.releaseServices = release
	}
	// Set up in-memory metrics exporter for testing.
	// The MeterProvider is created here but set as the global later (right
	// before module loading) under meterProviderMu — see the comment there.
	env.MetricReader = sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(env.MetricReader),
	)
	env.cleanups = append(env.cleanups, func() error { return meterProvider.Shutdown(context.Background()) })

	// Generate module configuration
	moduleConfigToml, err := env.generateModuleConfig()
	if err != nil {
		return fmt.Errorf("failed to generate module config: %w", err)
	}

	// Add tenant-level fields so WithRequestContext can resolve datacenter/env_color.
	// Only add if not already present (some tests provide their own via RawTOMLConfig).
	if !strings.Contains(moduleConfigToml, "datacenter") {
		moduleConfigToml = fmt.Sprintf("datacenter = \"integration-test-dc\"\n%s", moduleConfigToml)
	}
	if !strings.Contains(moduleConfigToml, "env_color") {
		moduleConfigToml = fmt.Sprintf("env_color = \"#76b900\"\n%s", moduleConfigToml)
	}
	if !strings.Contains(moduleConfigToml, "temporal_ui_base_url") {
		moduleConfigToml = fmt.Sprintf("temporal_ui_base_url = \"/\"\n%s", moduleConfigToml)
	}
	if !strings.Contains(moduleConfigToml, "workflow_logs_base_url") {
		moduleConfigToml = fmt.Sprintf("workflow_logs_base_url = \"http://grafana.test/d/test-dashboard?\"\n%s", moduleConfigToml)
	}

	// The process reads its secrets from the merged config's [secrets] table,
	// which includes Config.Secrets, as production static mode does.
	processConfigParsed, err := moduleloader.NewConfigFromTOML(moduleConfigToml)
	if err != nil {
		return fmt.Errorf("failed to parse process config: %w", err)
	}

	// Enable secrets
	secretsManager := secrets.NewManager(processConfigParsed.Secrets(), env.logger)
	secretsContextPropagator := secretsManager.NewContextPropagator()

	// Initialize temporal service
	clientOptions := []temporaltest.TemporalClientOption{
		temporaltest.WithContextPropagators(secretsContextPropagator, tenantcontext.NewPropagator(), identity.NewPropagator()),
	}
	if env.Config.MetricsHandler != nil {
		clientOptions = append(clientOptions, temporaltest.WithMetricsHandler(env.Config.MetricsHandler))
	}

	if env.Config.TracingInterceptor != nil {
		clientOptions = append(clientOptions, temporaltest.WithInterceptors(env.Config.TracingInterceptor))
	}

	var temporalInstance temporaltest.TemporalInstance
	if services := env.Config.Services; services != nil {
		temporalInstance, err = services.server.ConnectNamespace(env.ctx, env.logger, services.TemporalService.GetNamespace(), clientOptions...)
		if err != nil {
			return err
		}
		env.cleanups = append(env.cleanups, func() error { temporalInstance.Shutdown(); return nil })
	} else {
		temporalServer := env.Config.TemporalServer
		if temporalServer == nil {
			var options []temporaltest.ServerOption
			if env.Config.FastScheduling {
				options = append(options, temporaltest.WithFastScheduling())
			}
			temporalServer, err = temporaltest.StartServer(env.ctx, env.logger, options...)
			if err != nil {
				return fmt.Errorf("start Temporal: %w", err)
			}
			env.cleanups = append(env.cleanups, temporalServer.Close)
		}
		var namespaceErr error
		temporalInstance, namespaceErr = temporalServer.NewNamespace(env.ctx, env.logger, env.Config.TestName, clientOptions...)
		if namespaceErr != nil {
			return namespaceErr
		}
		env.cleanups = append(env.cleanups, func() error { temporalInstance.Shutdown(); return nil })

	}

	env.TemporalService = temporalInstance

	// Initialize runtime
	env.Runtime = scriptrt.NewRuntime(env.logger)

	// Initialize store
	var storeImpl store.Store
	var pgxStore *pgxstore.PGXStore
	if env.Config.MockDB {
		ms := mockstore.NewMockStore(mockstore.MockStoreData{})
		storeImpl = ms
		env.TenantStore = tenantstore.NewMockTenantStore()
	} else {

		var connectionURL string
		if env.Config.Services != nil {
			connectionURL = env.Config.Services.connectionURL
		} else {
			pgConfig := env.Config.PostgreSQL
			if pgConfig.TempDir == "" {
				pgConfig.TempDir = env.Config.TempDir
			}
			pg, startErr := postgres.Start(env.ctx, pgConfig)
			if startErr != nil {
				return startErr
			}
			env.cleanups = append(env.cleanups, pg.Close)
			if pgConfig.TemplatePath == "" {
				if migrateErr := schema.Migrate(env.ctx, env.logger, pg.ConnectionURL); migrateErr != nil {
					return migrateErr
				}
			}

			connectionURL = pg.ConnectionURL
		}

		ps, closeStore, storeErr := pgxstore.NewPGXStore(env.ctx, connectionURL, env.Runtime, env.logger)
		if storeErr != nil {
			return fmt.Errorf("failed to create pgx store: %w", storeErr)
		}
		env.cleanups = append(env.cleanups, func() error { closeStore(); return nil })
		pgxStore = ps
		storeImpl = pgxStore

		env.Pool, err = pgxpool.New(env.ctx, connectionURL)
		if err != nil {
			return fmt.Errorf("failed to create pgxpool: %w", err)
		}

		env.cleanups = append(env.cleanups, func() error { env.Pool.Close(); return nil })
		env.TenantStore = tenantstore.NewPgxTenantStore(env.Pool)
	}

	env.Store = storeImpl
	env.SignalStore = signalstore.New(env.Pool)

	// Create temporal worker (sessions enabled: noderegistry SetNodeIdentifiers uses CreateSession)
	env.activityDrain = &activityDrain{}
	interceptors := []interceptor.WorkerInterceptor{env.activityDrain}
	if env.Config.MetricsHandler != nil {
		interceptors = append(interceptors, telemetry.NewMetricTagsInterceptor(
			tenantcontext.MetricAttributesFromWorkflowContext, tenantcontext.MetricAttributesFromContext))
	}
	if env.Config.SkipSleep {
		interceptors = append(interceptors, &skipSleep{env: env})
	}
	if env.Config.ActivityHook != nil {
		interceptors = append(interceptors, &activityHook{hook: env.Config.ActivityHook})
	}
	if env.Config.ShortRetries {
		interceptors = append(interceptors, &shortRetries{})
	}
	env.TemporalWorker = worker.NewTemporalWorker(temporalInstance.GetClient(), core.ScriptWorkflowName, worker.WithEnableSessions(), worker.WithInterceptors(interceptors...), worker.TemporalWorkerOption(func(options *temporalworker.Options) { options.Identity = env.Config.WorkerIdentity }))

	// Register integration activities
	ia := &integrationActivities{store: env.Store}
	env.getAllFeatureFlagsFn = temporalutil.RegisterActivity(env.TemporalWorker, "integration", "get_all_feature_flags", ia.getAllFeatureFlagsFromStore, temporalutil.DefaultFastTimeout)

	// Ambient feature flags are initialized within workflows as needed

	env.RegisterExecuteFunctionWorkflow(clusterID, datacenterID) // this is used in script unit testing

	// When dynamic module loading is enabled, store the full config in the
	// tenant DB for runtime loading and pass an empty config to the static
	// loader so only builtins are created. Otherwise, store only the
	// tenant-level fields (datacenter, env_color, temporal_ui_base_url, etc.)
	// in the tenant DB — the UI reads these at request time via tenant context.
	staticConfigToml := moduleConfigToml
	tenantConfigToml := moduleConfigToml
	env.tenantConfigTOML = tenantConfigToml
	if env.Config.UseDynamicModuleLoading {
		staticConfigToml = ""
	}
	tenantWorkflowMode := workflowexec.ModeForDynamicLoading(env.Config.UseDynamicModuleLoading)
	if env.Config.TenantWorkflowMode != nil {
		tenantWorkflowMode = *env.Config.TenantWorkflowMode
	}
	env.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(tenantWorkflowMode)
	if env.TenantStore != nil {
		if err = env.TenantStore.UpsertDefaultTenant(env.ctx, tenant.DefaultTenantUUID, tenant.DefaultTenantID, tenantConfigToml); err != nil {
			return fmt.Errorf("failed to upsert default tenant: %w", err)
		}
	}

	moduleConfigParsed := processConfigParsed
	if env.Config.UseDynamicModuleLoading {
		moduleConfigParsed, err = moduleloader.NewConfigFromTOML(staticConfigToml)
		if err != nil {
			return fmt.Errorf("failed to parse module config: %w", err)
		}
	}
	env.processDatacenter = processConfigParsed.Config().Datacenter
	env.processCSP = processConfigParsed.Config().CSP
	tenantcontext.ConfigureMetricTenant(
		processConfigParsed.Config().DefaultTenantMetricLabel,
		env.processCSP,
		env.processDatacenter,
	)
	// Tests that mock slurm have no slurm config for the loader to read the
	// deployment cluster ID from; supply it explicitly (no-op when unset).
	moduleConfigParsed.SetClusterIDOverride(env.clusterID)

	// Mirror prod wiring: smoke-test scripts resolve from their embedded files
	// via an overlay on the script-execution engine's store.
	maestroStore, smokeErr := smokescripts.NewStore(env.Store)
	if smokeErr != nil {
		return fmt.Errorf("failed to build embedded smoke-test script store: %w", smokeErr)
	}
	maestro := core.New(maestroStore, env.Runtime, env.TemporalWorker, env.TemporalService.GetClient(), env.TenantWorkflowExecutor)
	env.Maestro = maestro

	authorizer := env.Config.Authorizer
	if authorizer == nil {
		authorizer = authz.NewAllowAllAuthorizer()
	}
	env.AuthMux = authz.NewAuthorizedMux(env.MaestroMux, authorizer)

	// Serialize SetMeterProvider + module loading so that parallel test
	// environments don't race on the global provider. Modules capture the
	// provider at construction time, so they must see *this* env's provider.
	meterProviderMu.Lock()
	otel.SetMeterProvider(meterProvider)
	staticModuleLoadResult, err := func() (*moduleloader.ModuleLoadResult, error) {
		defer meterProviderMu.Unlock()
		// Agent tool code runs in its own session, which needs the call recorder too.
		loadOptions := append(slices.Clone(env.Config.ModuleLoadOptions), moduleloader.WithConstructorForTest(agent.ModuleName, agent.ConstructForTest(agent.WithFunctionHooksForTest(env.recordCall))))
		return moduleloader.NewModulesFromParsedTOMLConfig(env.ctx, moduleConfigParsed, env.AuthMux, env.Pool, env.logger, maestro, loadOptions...)
	}()
	if err != nil {
		return fmt.Errorf("failed to initialize modules: %w", err)
	}

	env.Runtime.LoadModules(staticModuleLoadResult.Modules)
	env.LoadedModules = staticModuleLoadResult.Modules
	if env.Config.Services != nil {
		names := env.LoadedModules.ModuleNames()
		slices.Sort(names)
		for _, name := range names {
			module, _ := env.LoadedModules.GetModule(name)
			if closer, ok := module.(interface{ Close() error }); ok {
				env.cleanups = append(env.cleanups, closer.Close)
			}
		}
	}
	env.Runtime.LoadModules(scriptrt.NewModules(env.Config.AdditionalModules...))

	dynamicDefinitionOptions := env.Config.DynamicDefinitionOptions

	var dynamicInfra moduleloader.ModuleInfra
	if env.Config.UseDynamicModuleLoading {
		dynamicInfra = moduleloader.NoopModuleInfra()
		dynamicInfra.Store = env.Store
		dynamicInfra.Pool = env.Pool
		dynamicInfra.Logger = env.logger
		dynamicInfra.Authorizer = authorizer
		dynamicInfra.TenantWorkflowExecutor = env.TenantWorkflowExecutor
	}

	// Create TenantManager with all options (mirrors cmd/maestro/app).
	tmOpts := []tenantmanager.TenantManagerOption{
		tenantmanager.WithStaticModules(staticModuleLoadResult.UIRegistry),
		tenantmanager.WithDynamicUIBuilder(dynamicDefinitionOptions...),
	}
	env.TenantManager = tenantmanager.NewTenantManager(env.TenantStore, tmOpts...)

	cachedRuntimeBuilder := moduleloader.NewCachedRuntimeBuilder(env.logger, env.TenantWorkflowExecutor, dynamicDefinitionOptions...)
	uncachedRuntimeBuilder := func(cfg string) (*scriptrt.Runtime, error) {
		return moduleloader.ConstructRuntimeFromTOML(env.logger, cfg, env.TenantWorkflowExecutor, dynamicDefinitionOptions...)
	}

	tenantRuntimeBuilder := func(ctx context.Context, tenantID string) (*scriptrt.Runtime, error) {
		snapshot, fetchErr := env.TenantManager.GetDynamicConfigSnapshot(ctx, tenantID)
		if fetchErr != nil {
			return nil, fetchErr
		}
		return cachedRuntimeBuilder(tenantID, snapshot.ConfigTOML)
	}
	maestro.SetTenantRuntimeBuilder(tenantRuntimeBuilder)
	if pgxStore != nil {
		pgxStore.SetTenantRuntimeBuilder(tenantRuntimeBuilder)
	}
	maestro.SetConfigRefRuntimeBuilder(func(ctx context.Context, tenantID string, ref tenant.ConfigRef) (*scriptrt.Runtime, error) {
		snapshot, fetchErr := env.TenantManager.GetDynamicConfigSnapshotByRef(ctx, tenantID, ref)
		if fetchErr != nil {
			return nil, fetchErr
		}
		return uncachedRuntimeBuilder(snapshot.ConfigTOML)
	})

	// Set up dynamic module loading for the script server and workflow runtime.
	var dynamicConfigFetcher scriptworkflow.DynamicConfigFetcher
	var runtimeBuilder scriptworkflow.RuntimeBuilder
	scriptServerOpts := []scriptworkflow.WorkflowRunnerOption{
		scriptworkflow.WithFunctionHooks(env.recordCall),
	}
	if env.Config.UseDynamicModuleLoading {
		dynamicConfigFetcher = func(ctx context.Context, tenantID string, ref tenant.ConfigRef) (string, error) {
			if !ref.IsZero() {
				snapshot, fetchErr := env.TenantManager.GetDynamicConfigSnapshotByRef(ctx, tenantID, ref)
				if fetchErr != nil {
					return "", fetchErr
				}
				return snapshot.ConfigTOML, nil
			}
			snapshot, fetchErr := env.TenantManager.GetDynamicConfigSnapshot(ctx, tenantID)
			if fetchErr != nil {
				return "", fetchErr
			}
			return snapshot.ConfigTOML, nil
		}
		runtimeBuilder = uncachedRuntimeBuilder
		env.runtimeBuilder = runtimeBuilder
		scriptServerOpts = append(scriptServerOpts, scriptworkflow.WithTenantRuntimeBuilder(cachedRuntimeBuilder))
	}

	if env.Config.TraceScriptFunctions {
		if env.Config.TracingInterceptor == nil {
			return fmt.Errorf("script function tracing requires a tracing interceptor")
		}
		scriptServerOpts = append(scriptServerOpts, scriptworkflow.WithFunctionTracing())
	}

	// Initialize script server
	env.ScriptServer, err = scriptserver.NewScriptServer(
		env.logger,
		"",
		"", // temporalUIBaseURL - empty for tests
		maestro,
		dynamicConfigFetcher,
		runtimeBuilder,
		scriptServerOpts...,
	)
	if err != nil {
		return fmt.Errorf("failed to create script server: %w", err)
	}

	// Match production route availability; bundle releases require the PostgreSQL store.
	if pgxStore != nil {
		bundleRuntimeBuilder := func(_ context.Context, _ uuid.UUID, configTOML string) (*scriptrt.Runtime, error) {
			return moduleloader.ConstructRuntimeFromTOML(env.logger, configTOML, env.TenantWorkflowExecutor, dynamicDefinitionOptions...)
		}
		scriptbundleapi.NewServer(
			env.logger,
			env.TenantManager,
			scriptbundleplan.New(pgxStore, bundleRuntimeBuilder),
			scriptbundlerelease.New(pgxStore, bundleRuntimeBuilder),
			pgxStore,
			authorizer,
		).RegisterRoutes(env.MaestroMux)
	}

	// Start HTTP server
	if err = env.startHTTPServer(); err != nil {
		return fmt.Errorf("failed to start HTTP server: %w", err)
	}

	// Register the module schedule reconciler using the same dynamic config path
	// and additional module specs as the dynamic workflow/activity runtime.
	msw := moduleloader.RegisterModuleScheduleSync(
		env.TemporalWorker,
		env.logger,
		env.TenantStore,
		env.TenantManager,
		env.Store,
		env.Runtime,
		staticModuleLoadResult.Modules,
		env.TenantWorkflowExecutor,
		maestro.MaterializedViewManager,
		env.Config.UseDynamicModuleLoading,
		dynamicDefinitionOptions...,
	)
	if schedErr := workflowexec.Global().CreateOrUpdateSchedule(env.ctx, env.TemporalService.GetClient(), msw.ScheduleRequest(env.TemporalWorker.TaskQueue())); schedErr != nil {
		return fmt.Errorf("failed to create module schedule sync bootstrap schedule: %w", schedErr)
	}

	// Register dynamic activities and workflows only when dynamic module loading is enabled.
	if env.Config.UseDynamicModuleLoading {
		env.TemporalWorker.RegisterDynamicActivity(moduleloader.DynamicActivityDefinition(
			env.TenantManager,
			dynamicInfra,
			dynamicDefinitionOptions...,
		))
		env.TemporalWorker.RegisterActivity(moduleloader.DynamicConfigActivityName, moduleloader.DynamicConfigActivity(env.TenantManager))
		env.TemporalWorker.RegisterDynamicWorkflow(moduleloader.DynamicWorkflowDefinition(dynamicInfra, dynamicDefinitionOptions...))
	}

	if env.Config.SetupEnvBeforeWorkerStartHook != nil {
		if hookErr := env.Config.SetupEnvBeforeWorkerStartHook(env); hookErr != nil {
			return fmt.Errorf("failed before worker start hook: %w", hookErr)
		}
	}

	// Start temporal worker
	shutdown, err := env.TemporalWorker.Start()
	if err != nil {
		return fmt.Errorf("failed to start temporal worker: %w", err)
	}

	env.stopWorker = shutdown

	// Trigger the reconciler once so module-provided schedules (e.g. slurm's
	// SyncSlurmDB, nautobot's process_callbacks_schedule) are materialized
	// before any test code runs. In production these appear on the first
	// reconciler tick (~3 min after boot) -- the old static load path used to
	// create them eagerly, and integration tests expect them present.
	reconcilerRun, err := temporaltest.TriggerScheduledWorkflow(env.ctx, env.TemporalService.GetClient(), moduleloader.SyncModuleSchedulesScheduleID, client.ScheduleTriggerOptions{Overlap: enums.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE})
	if err != nil {
		return err
	}
	if err := reconcilerRun.Get(env.ctx, nil); err != nil {
		return fmt.Errorf("failed to run initial module schedule reconciler: %w", err)
	}

	return env.SeedScripts(env.Config.Scripts)
}
