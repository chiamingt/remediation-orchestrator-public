// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pgxstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleapi"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleplan"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundlerelease"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

func TestBundleHTTPInitializesExistingTenant(t *testing.T) {
	db := newTestStore(t)
	tenantUUID := uuid.New()
	tenantID := "bundle-initialization-test"
	insertTestTenant(t, db, tenantUUID)
	setActiveTestConfig(t, db, tenantUUID, "")
	tenantCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())

	stable, err := db.AddNewScript(tenantCtx, "desired.star", "value = 1\n", "legacy")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.AddNewScript(tenantCtx, "desired.star", "value = 2\n", "legacy"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.AddNewScript(tenantCtx, "server-only.star", "value = 3\n", "legacy"); err != nil {
		t.Fatal(err)
	}
	archived, err := db.AddNewScript(tenantCtx, "archived.star", "value = 9\n", "legacy")
	if err != nil {
		t.Fatal(err)
	}
	if err = db.UpdateVersionTrafficPercentage(tenantCtx, archived.ID, store.ScriptVersionDesignationLatest, 100, "operator"); err != nil {
		t.Fatal(err)
	}
	if err = db.ArchiveScriptsByName(tenantCtx, "archived.star", "operator"); err != nil {
		t.Fatal(err)
	}
	otherTenant := uuid.New()
	insertTestTenant(t, db, otherTenant)
	otherCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), otherTenant.String())
	if _, err = db.AddNewScript(otherCtx, "other-tenant.star", "value = 10\n", "legacy"); err != nil {
		t.Fatal(err)
	}
	if err = db.UpdateVersionTrafficPercentage(
		tenantCtx,
		stable.ID,
		store.ScriptVersionDesignationStable,
		80,
		"operator",
	); err != nil {
		t.Fatal(err)
	}

	runtimeBuilder := func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
		return scriptrt.NewRuntime(slogt.New(t)), nil
	}
	server := scriptbundleapi.NewServer(
		slogt.New(t),
		bundleIntegrationTenantResolver{tenantID: tenantID, tenantUUID: tenantUUID},
		scriptbundleplan.New(db, runtimeBuilder),
		scriptbundlerelease.New(db, runtimeBuilder),
		db,
		authz.NewAllowAllAuthorizer(),
	)
	mux := http.NewServeMux()
	server.RegisterRoutes(router.WithRouteTags(mux))

	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{{
			Path:    "scripts/desired.star",
			Content: "value = 4\n",
		}},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	planRequest := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/tenant/"+tenantID+"/bundle/plan",
		bytes.NewReader(body),
	)
	planRequest.Header.Set("Content-Type", scriptbundleapi.MediaType)
	planResponse := httptest.NewRecorder()
	mux.ServeHTTP(planResponse, planRequest)
	if planResponse.Code != http.StatusOK {
		t.Fatalf("plan status = %d, body = %s", planResponse.Code, planResponse.Body.String())
	}
	var plan scriptbundleplan.Plan
	if err = json.Unmarshal(planResponse.Body.Bytes(), &plan); err != nil {
		t.Fatal(err)
	}
	if !plan.Valid || len(plan.Remove) != 0 {
		t.Fatalf("plan = %+v", plan)
	}

	deployRequest := httptest.NewRequest(
		http.MethodPut,
		"/api/v1/tenant/"+tenantID+"/bundle",
		bytes.NewReader(body),
	)
	deployRequest.Header.Set("Content-Type", scriptbundleapi.MediaType)
	deployRequest.Header.Set("If-Match", scriptbundleapi.GenerationETag(plan.BaseGeneration))
	deployResponse := httptest.NewRecorder()
	mux.ServeHTTP(deployResponse, deployRequest)
	if deployResponse.Code != http.StatusOK {
		t.Fatalf("deploy status = %d, body = %s", deployResponse.Code, deployResponse.Body.String())
	}
	var deployment scriptbundleapi.DeploymentResponse
	if err = json.Unmarshal(deployResponse.Body.Bytes(), &deployment); err != nil {
		t.Fatal(err)
	}
	if deployment.Outcome != scriptbundlerelease.OutcomeActivated ||
		deployment.Generation != plan.BaseGeneration+1 {
		t.Fatalf("deployment = %+v", deployment)
	}

	snapshot, err := db.ReadBundleSnapshot(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Generation != deployment.Generation {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	names, err := db.GetAllScriptNames(tenantCtx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, []string{"desired.star", "server-only.star"}) {
		t.Fatalf("visible scripts = %v", names)
	}
	latest, err := db.GetLatestVersionOfScript(tenantCtx, "desired.star")
	if err != nil {
		t.Fatal(err)
	}
	assertTrafficPolicy(t, db, tenantUUID, "desired.star", stable.ID, 80, latest.ID, 20)
	retained, err := db.GetLatestVersionOfScript(tenantCtx, "server-only.star")
	if err != nil || retained.Contents != "value = 3\n" {
		t.Fatalf("retained script = %+v, error = %v", retained, err)
	}
	var storedDigest string
	if err = db.Pool().QueryRow(t.Context(), `
		SELECT encode(release.bundle_digest, 'hex') FROM tenants tenant
		JOIN script_releases release ON release.id = tenant.active_script_release_id
		WHERE tenant.uuid = @tenant_uuid`, pgx.NamedArgs{"tenant_uuid": tenantUUID},
	).Scan(&storedDigest); err != nil || storedDigest != plan.ReleaseIdentity.BundleDigest.String() {
		t.Fatalf("stored digest = %s, plan = %s, error = %v", storedDigest, plan.ReleaseIdentity.BundleDigest, err)
	}

	// A later upload is still additive after the first release.
	payload.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/new.star", Content: "value = 5\n"}}
	body, err = json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	planRequest = httptest.NewRequest(http.MethodPost, "/api/v1/tenant/"+tenantID+"/bundle/plan", bytes.NewReader(body))
	planRequest.Header.Set("Content-Type", scriptbundleapi.MediaType)
	planResponse = httptest.NewRecorder()
	mux.ServeHTTP(planResponse, planRequest)
	plan = scriptbundleplan.Plan{}
	if err = json.Unmarshal(planResponse.Body.Bytes(), &plan); err != nil || planResponse.Code != http.StatusOK ||
		!plan.Valid || len(plan.Remove) != 0 {
		t.Fatalf("managed plan = %+v, status = %d, error = %v", plan, planResponse.Code, err)
	}
	for _, wantOutcome := range []scriptbundlerelease.Outcome{scriptbundlerelease.OutcomeActivated, scriptbundlerelease.OutcomeAlreadyActive} {
		deployRequest = httptest.NewRequest(http.MethodPut, "/api/v1/tenant/"+tenantID+"/bundle", bytes.NewReader(body))
		deployRequest.Header.Set("Content-Type", scriptbundleapi.MediaType)
		deployRequest.Header.Set("If-Match", scriptbundleapi.GenerationETag(plan.BaseGeneration))
		deployResponse = httptest.NewRecorder()
		mux.ServeHTTP(deployResponse, deployRequest)
		if err = json.Unmarshal(deployResponse.Body.Bytes(), &deployment); err != nil || deployResponse.Code != http.StatusOK || deployment.Outcome != wantOutcome {
			t.Fatalf("managed deploy = %+v, status = %d, error = %v", deployment, deployResponse.Code, err)
		}
	}
	names, err = db.GetAllScriptNames(tenantCtx)
	if err != nil || !slices.Equal(names, []string{"desired.star", "new.star", "server-only.star"}) {
		t.Fatalf("managed visible scripts = %v, error = %v", names, err)
	}
}

func TestBundleHTTPInitializesEmptyTenant(t *testing.T) {
	db := newTestStore(t)
	tenantUUID := uuid.New()
	insertTestTenant(t, db, tenantUUID)
	setActiveTestConfig(t, db, tenantUUID, "")
	handler, _ := newEditHandler(t, db, tenantUUID)
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/main.star", Content: "load(\"helper.star\", \"result\")\nanswer = result\n"},
			{Path: "scripts/helper.star", Content: "load(\"library.star\", \"value\")\nresult = value\n"},
			{Path: "scripts/library.star", Content: "value = 1\n"},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/tenant/edit-test/bundle/plan", bytes.NewReader(body))
	request.Header.Set("Content-Type", scriptbundleapi.MediaType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var plan scriptbundleplan.Plan
	if err = json.Unmarshal(response.Body.Bytes(), &plan); err != nil || response.Code != http.StatusOK || !plan.Valid || len(plan.Create) != len(payload.Files) {
		t.Fatalf("first plan = %+v, status = %d, error = %v", plan, response.Code, err)
	}
	deploy := func(payload scriptbundle.ScriptBundlePayload, generation int64) int64 {
		t.Helper()
		response := bundleRequest(t, handler, http.MethodPut, "/api/v1/tenant/edit-test/bundle", payload, generation, http.StatusOK)
		var deployment scriptbundleapi.DeploymentResponse
		if err := json.Unmarshal(response.Body.Bytes(), &deployment); err != nil {
			t.Fatal(err)
		}
		if deployment.Outcome != scriptbundlerelease.OutcomeActivated || deployment.Generation != generation+1 {
			t.Fatalf("deployment at generation %d = %+v", generation, deployment)
		}
		return deployment.Generation
	}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	latest := func(name string) uuid.UUID {
		t.Helper()
		script, err := db.GetLatestVersionOfScript(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return script.ID
	}
	assertPin := func(parent uuid.UUID, name string, dependency uuid.UUID) {
		t.Helper()
		want := scriptrt.DependencyEdge{
			Name:               name,
			DependencyScriptID: dependency,
			Resolution:         scriptrt.DependencyResolutionPinned,
		}
		edges, err := db.GetScriptDependencies(ctx, parent)
		if err != nil || len(edges) != 1 || edges[0] != want {
			t.Fatalf("dependencies of %s = %+v, error = %v, want %+v", parent, edges, err, want)
		}
	}

	generation := deploy(payload, plan.BaseGeneration)
	main1, helper1, library1 := latest("main.star"), latest("helper.star"), latest("library.star")
	assertPin(main1, "helper.star", helper1)
	assertPin(helper1, "library.star", library1)
	assertRowCount(t, db, `SELECT count(*) FROM scripts script JOIN tenants tenant
		ON script.script_release_id = tenant.active_script_release_id
		WHERE tenant.uuid = @tenant_uuid`, pgx.NamedArgs{"tenant_uuid": tenantUUID}, 3)

	// An upload of only the library must re-pin both retained callers without
	// changing the dependencies of scripts from the previous release.
	payload.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/library.star", Content: "value = 2\n"}}
	deploy(payload, generation)
	main2, helper2, library2 := latest("main.star"), latest("helper.star"), latest("library.star")
	if main2 == main1 || helper2 == helper1 || library2 == library1 {
		t.Fatal("expected new revisions for the library and both callers")
	}
	assertPin(main1, "helper.star", helper1)
	assertPin(helper1, "library.star", library1)
	assertPin(main2, "helper.star", helper2)
	assertPin(helper2, "library.star", library2)
}

func TestBundleHTTPRejectsSyntaxErrorAtomically(t *testing.T) {
	db := newTestStore(t)
	tenantUUID := uuid.New()
	insertTestTenant(t, db, tenantUUID)
	setActiveTestConfig(t, db, tenantUUID, "")
	handler, _ := newEditHandler(t, db, tenantUUID)
	before, err := db.ReadBundleSnapshot(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest:      scriptbundle.ScriptBundleManifest{SchemaVersion: scriptbundle.ManifestSchemaVersion},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/a.star", Content: "value = 1\n"},
			{Path: "scripts/b.star", Content: "def broken(:"},
		},
	}
	const path = "/api/v1/tenant/edit-test/bundle"
	response := bundleRequest(t, handler, http.MethodPut, path, payload, before.Generation, http.StatusUnprocessableEntity)
	if !bytes.Contains(response.Body.Bytes(), []byte("b.star")) {
		t.Fatalf("expected diagnostic for b.star, got %s", response.Body.String())
	}
	after, err := db.ReadBundleSnapshot(t.Context(), tenantUUID)
	if err != nil || after.Generation != before.Generation || len(after.Scripts) != 0 {
		t.Fatalf("rejected upload left snapshot %+v, error = %v", after, err)
	}

	payload.Files[1].Content = "value = 2\n"
	bundleRequest(t, handler, http.MethodPut, path, payload, before.Generation, http.StatusOK)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	names, err := db.GetAllScriptNames(ctx)
	if err != nil || !slices.Equal(names, []string{"a.star", "b.star"}) {
		t.Fatalf("scripts after retry = %v, error = %v", names, err)
	}
}

type bundleIntegrationTenantResolver struct {
	tenantID   string
	tenantUUID uuid.UUID
}

func (r bundleIntegrationTenantResolver) ResolveTenant(
	_ context.Context,
	tenantID string,
) (*tenant.TenantInfo, error) {
	if tenantID != r.tenantID {
		return nil, tenantstore.ErrTenantNotFound
	}
	return &tenant.TenantInfo{Tenant: &tenantstore.Tenant{
		UUID: r.tenantUUID,
		ID:   &r.tenantID,
	}}, nil
}
