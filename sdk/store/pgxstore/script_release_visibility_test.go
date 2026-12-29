// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pgxstore_test

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func testScriptGeneration(t *testing.T, s *pgxstore.PGXStore, tenantUUID uuid.UUID) int64 {
	t.Helper()
	var generation int64
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT script_generation FROM tenants WHERE uuid = @tenant_uuid`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID},
	).Scan(&generation); err != nil {
		t.Fatalf("read script generation: %v", err)
	}
	return generation
}

func insertTestScriptRelease(
	t *testing.T,
	s *pgxstore.PGXStore,
	tenantUUID uuid.UUID,
	generation int64,
) uuid.UUID {
	t.Helper()
	var releaseID uuid.UUID
	if err := s.Pool().QueryRow(t.Context(), `
		INSERT INTO script_releases (
			tenant_uuid, generation, bundle_digest, script_runtime_digest,
			manifest, actor_issuer, actor_subject
		)
		VALUES (
			@tenant_uuid, @generation, @digest, @digest,
			'{}'::jsonb, 'test-issuer', 'test-subject'
		)
		RETURNING id`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"generation":  generation,
			"digest":      bytes.Repeat([]byte{byte(generation)}, 32),
		},
	).Scan(&releaseID); err != nil {
		t.Fatalf("insert script release %d: %v", generation, err)
	}
	return releaseID
}

func insertTestReleaseScript(
	t *testing.T,
	s *pgxstore.PGXStore,
	tenantUUID, releaseID uuid.UUID,
	name, contents string,
) uuid.UUID {
	t.Helper()
	var scriptID uuid.UUID
	if err := s.Pool().QueryRow(t.Context(), `
		INSERT INTO scripts (tenant_uuid, script_release_id, name, contents)
		VALUES (@tenant_uuid, @release_id, @name, @contents)
		RETURNING id`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"release_id":  releaseID,
			"name":        name,
			"contents":    contents,
		},
	).Scan(&scriptID); err != nil {
		t.Fatalf("insert release script %q: %v", name, err)
	}
	return scriptID
}

func activateTestScriptRelease(
	t *testing.T,
	s *pgxstore.PGXStore,
	tenantUUID, releaseID uuid.UUID,
	generation int64,
) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `
		UPDATE tenants
		SET script_generation = @generation, active_script_release_id = @release_id
		WHERE uuid = @tenant_uuid`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"generation":  generation,
			"release_id":  releaseID,
		},
	); err != nil {
		t.Fatalf("activate script release %d: %v", generation, err)
	}
}

func TestReleaseVisibilityAndLegacyWriterFence(t *testing.T) {
	s := newTestStore(t)
	tenantUUID := uuid.New()
	insertTestTenant(t, s, tenantUUID)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())

	legacy, legacyErr := s.AddNewScript(ctx, "shared.star", "legacy contents", "legacy-user")
	if legacyErr != nil {
		t.Fatalf("insert legacy script: %v", legacyErr)
	}
	legacyOnly, addErr := s.AddNewScript(ctx, "legacy-only.star", "legacy only", "legacy-user")
	if addErr != nil {
		t.Fatalf("insert legacy-only script: %v", addErr)
	}

	releaseGeneration := testScriptGeneration(t, s, tenantUUID) + 1
	releaseID := insertTestScriptRelease(t, s, tenantUUID, releaseGeneration)
	releaseScriptID := insertTestReleaseScript(
		t, s, tenantUUID, releaseID, "shared.star", "release contents",
	)
	releaseDependencyID := insertTestReleaseScript(
		t, s, tenantUUID, releaseID, "release-only.star", "release only",
	)
	if _, insertErr := s.Pool().Exec(ctx, `
		INSERT INTO script_dependencies (
			dependent_script_id, dependency_script_name, dependency_script_id
		)
		VALUES (@script_id, 'release-only.star', @dependency_id)`,
		pgx.NamedArgs{"script_id": releaseScriptID, "dependency_id": releaseDependencyID},
	); insertErr != nil {
		t.Fatalf("insert pinned dependency: %v", insertErr)
	}
	if _, insertErr := s.Pool().Exec(ctx, `
		INSERT INTO script_versions_config (
			script_id, script_name, designation, traffic_percentage, updated_by, tenant_uuid
		)
		VALUES (@script_id, 'shared.star', 'latest', 100, 'test', @tenant_uuid)`,
		pgx.NamedArgs{"script_id": releaseScriptID, "tenant_uuid": tenantUUID},
	); insertErr != nil {
		t.Fatalf("insert staged traffic setting: %v", insertErr)
	}

	got, getErr := s.GetLatestVersionOfScript(ctx, "shared.star")
	if getErr != nil || got.ID != legacy.ID {
		t.Fatalf("latest before activation = (%v, %v), want legacy %s", got, getErr, legacy.ID)
	}
	if _, stagedErr := s.GetLatestVersionOfScript(ctx, "release-only.star"); !errors.Is(stagedErr, store.ErrRowNotFound) {
		t.Fatalf("staged release-only script error = %v, want ErrRowNotFound", stagedErr)
	}
	_, stagedLatest, trafficErr := s.GetStableAndLatestVersions(ctx, "shared.star")
	if trafficErr != nil || stagedLatest != nil {
		t.Fatalf("latest traffic before activation = (%v, %v), want nil", stagedLatest, trafficErr)
	}

	activateTestScriptRelease(t, s, tenantUUID, releaseID, releaseGeneration)

	got, getErr = s.GetLatestVersionOfScript(ctx, "shared.star")
	if getErr != nil || got.ID != releaseScriptID {
		t.Fatalf("latest after activation = (%v, %v), want release %s", got, getErr, releaseScriptID)
	}
	_, activeLatest, trafficErr := s.GetStableAndLatestVersions(ctx, "shared.star")
	if trafficErr != nil || activeLatest == nil || activeLatest.Script.ID != releaseScriptID {
		t.Fatalf("latest traffic after activation = (%v, %v), want release %s", activeLatest, trafficErr, releaseScriptID)
	}
	names, listErr := s.GetAllScriptNames(ctx)
	if listErr != nil {
		t.Fatalf("list active script names: %v", listErr)
	}
	if !slices.Equal(names, []string{"release-only.star", "shared.star"}) {
		t.Fatalf("active script names = %v", names)
	}
	edges, dependencyErr := s.GetScriptDependencies(ctx, releaseScriptID)
	if dependencyErr != nil || len(edges) != 1 || edges[0].DependencyScriptID != releaseDependencyID {
		t.Fatalf("active dependency edges = (%v, %v)", edges, dependencyErr)
	}
	if trafficErr := s.UpdateVersionTrafficPercentage(
		ctx,
		legacyOnly.ID,
		store.ScriptVersionDesignationStable,
		100,
		"legacy-user",
	); trafficErr == nil || !strings.Contains(trafficErr.Error(), "no active script") {
		t.Fatalf("traffic update for omitted script error = %v, want no active script", trafficErr)
	}

	entrypoint := scriptrt.NewTestEntrypoint(
		"test",
		scriptrt.EntrypointTypeHTTP,
		releaseScriptID,
		"shared.star",
	)
	legacyWrites := []struct {
		name string
		run  func() error
	}{
		{name: "add script", run: func() error {
			_, err := s.AddNewScript(ctx, "new.star", "new", "legacy-user")
			return err
		}},
		{name: "atomic script write", run: func() error {
			_, err := s.WriteScriptsAtomically(ctx, []store.ScriptWrite{{
				ScriptName:     "new.star",
				ScriptContents: "new",
			}}, "legacy-user")
			return err
		}},
		{name: "archive", run: func() error {
			return s.ArchiveScriptsByName(ctx, "shared.star", "legacy-user")
		}},
		{name: "dependency", run: func() error {
			return s.InsertScriptDependencies(ctx, releaseScriptID, []scriptrt.DependencyEdge{{
				Name:               "release-only.star",
				DependencyScriptID: releaseDependencyID,
			}}, "legacy-user")
		}},
		{name: "entrypoint", run: func() error {
			return s.AddOrUpdateEntrypoint(ctx, entrypoint)
		}},
		{name: "workflow", run: func() error {
			return s.UpsertWorkflow(ctx, "shared.star", "workflow", nil)
		}},
	}
	for _, write := range legacyWrites {
		t.Run(write.name, func(t *testing.T) {
			if err := write.run(); !errors.Is(err, store.ErrScriptsManaged) {
				t.Fatalf("error = %v, want ErrScriptsManaged", err)
			}
		})
	}

	generationAfterRejectedWrites := testScriptGeneration(t, s, tenantUUID)
	if generationAfterRejectedWrites != releaseGeneration {
		t.Fatalf("generation after rejected writes = %d, want %d", generationAfterRejectedWrites, releaseGeneration)
	}
}

func TestStableTrafficRejectsStagedReleaseAndKeepsHistory(t *testing.T) {
	s := newTestStore(t)
	tenantUUID := uuid.New()
	insertTestTenant(t, s, tenantUUID)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	if _, err := s.AddNewScript(ctx, "traffic.star", "legacy", "legacy-user"); err != nil {
		t.Fatalf("insert legacy script: %v", err)
	}

	firstReleaseID := insertTestScriptRelease(t, s, tenantUUID, 2)
	firstScriptID := insertTestReleaseScript(
		t, s, tenantUUID, firstReleaseID, "traffic.star", "release one",
	)
	if _, err := s.Pool().Exec(ctx, `
		INSERT INTO script_versions_config (
			script_id, script_name, designation, traffic_percentage, updated_by, tenant_uuid
		)
		VALUES (@script_id, 'traffic.star', 'stable', 100, 'test', @tenant_uuid)`,
		pgx.NamedArgs{"script_id": firstScriptID, "tenant_uuid": tenantUUID},
	); err != nil {
		t.Fatalf("insert staged stable config: %v", err)
	}

	stable, _, err := s.GetStableAndLatestVersions(ctx, "traffic.star")
	if err != nil {
		t.Fatalf("read staged traffic: %v", err)
	}
	if stable != nil {
		t.Fatalf("staged release selected as stable: %s", stable.Script.ID)
	}
	if trafficErr := s.UpdateVersionTrafficPercentage(
		ctx,
		firstScriptID,
		store.ScriptVersionDesignationStable,
		100,
		"test-user",
	); trafficErr == nil {
		t.Fatal("staged release was accepted as stable")
	}

	activateTestScriptRelease(t, s, tenantUUID, firstReleaseID, 2)
	if trafficErr := s.UpdateVersionTrafficPercentage(
		ctx,
		firstScriptID,
		store.ScriptVersionDesignationStable,
		100,
		"test-user",
	); trafficErr != nil {
		t.Fatalf("set active release stable: %v", trafficErr)
	}

	secondReleaseID := insertTestScriptRelease(t, s, tenantUUID, 3)
	secondScriptID := insertTestReleaseScript(
		t, s, tenantUUID, secondReleaseID, "traffic.star", "release two",
	)
	activateTestScriptRelease(t, s, tenantUUID, secondReleaseID, 3)
	if trafficErr := s.UpdateVersionTrafficPercentage(
		ctx,
		firstScriptID,
		store.ScriptVersionDesignationStable,
		80,
		"test-user",
	); trafficErr != nil {
		t.Fatalf("adjust historical stable release: %v", trafficErr)
	}

	stable, latest, err := s.GetStableAndLatestVersions(ctx, "traffic.star")
	if err != nil {
		t.Fatalf("read active traffic: %v", err)
	}
	if stable == nil || stable.Script.ID != firstScriptID {
		t.Fatalf("stable = %v, want historical script %s", stable, firstScriptID)
	}
	if latest == nil || latest.Script.ID != secondScriptID {
		t.Fatalf("latest = %v, want active script %s", latest, secondScriptID)
	}
}

func TestLegacyWriterRejectsDeletedTenant(t *testing.T) {
	s := newTestStore(t)
	tenantUUID := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	if _, err := s.Pool().Exec(ctx, `
		INSERT INTO tenants (uuid, id, status, deleted_at)
		VALUES (@tenant_uuid, 'deleted-script-tenant', 'suspended', NOW())`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID},
	); err != nil {
		t.Fatalf("insert deleted tenant: %v", err)
	}

	if _, err := s.AddNewScript(ctx, "deleted.star", "contents", "legacy-user"); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("write error = %v, want ErrRowNotFound", err)
	}

	var generation int64
	var scriptCount int
	if err := s.Pool().QueryRow(ctx, `
		SELECT script_generation,
		       (SELECT COUNT(*) FROM scripts WHERE tenant_uuid = @tenant_uuid)
		FROM tenants
		WHERE uuid = @tenant_uuid`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID},
	).Scan(&generation, &scriptCount); err != nil {
		t.Fatalf("read deleted tenant state: %v", err)
	}
	if generation != 0 || scriptCount != 0 {
		t.Fatalf("deleted tenant state = generation %d, scripts %d; want zero values", generation, scriptCount)
	}
}
