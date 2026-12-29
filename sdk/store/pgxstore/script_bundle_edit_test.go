// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pgxstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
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
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

func editRuntime(t *testing.T) scriptbundlerelease.RuntimeBuilder {
	t.Helper()
	return func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
		return scriptrt.NewRuntime(slogt.New(t)), nil
	}
}

func newEditHandler(t *testing.T, db *pgxstore.PGXStore, tenantUUID uuid.UUID) (http.Handler, *scriptbundlerelease.Engine) {
	t.Helper()
	runtime := editRuntime(t)
	engine := scriptbundlerelease.New(db, runtime)
	server := scriptbundleapi.NewServer(slogt.New(t), bundleIntegrationTenantResolver{tenantID: "edit-test", tenantUUID: tenantUUID}, scriptbundleplan.New(db, scriptbundleplan.RuntimeBuilder(runtime)), engine, db, authz.NewAllowAllAuthorizer())
	mux := http.NewServeMux()
	server.RegisterRoutes(router.WithRouteTags(mux))
	return mux, engine
}

func editBundleRequest(t *testing.T, handler http.Handler, method string, payload scriptbundle.ScriptBundlePayload, generation int64, wantStatus int) *httptest.ResponseRecorder {
	t.Helper()
	return bundleRequest(t, handler, method, "/api/v1/tenant/edit-test/edit/bundle", payload, generation, wantStatus)
}

func bundleRequest(t *testing.T, handler http.Handler, method, path string, payload scriptbundle.ScriptBundlePayload, generation int64, wantStatus int) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(method, path, bytes.NewReader(body))
	request.Header.Set("Content-Type", scriptbundleapi.MediaType)
	request.Header.Set("If-Match", scriptbundleapi.GenerationETag(generation))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != wantStatus {
		t.Fatalf("%s status=%d, want=%d, body=%s", method, response.Code, wantStatus, response.Body.String())
	}
	return response
}

func TestScriptBundleEditInitializationAndValidation(t *testing.T) {
	db := newTestStore(t)
	tenantUUID := uuid.New()
	insertTestTenant(t, db, tenantUUID)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	for name, content := range map[string]string{"shared.star": "value = 1\n", "main.star": "load(\"shared.star\", \"value\")\nx = value\n", "archived.star": "unused = 1\n"} {
		if _, err := db.AddNewScript(ctx, name, content, "test"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.ArchiveScriptsByName(ctx, "archived.star", "test"); err != nil {
		t.Fatal(err)
	}
	setActiveTestConfig(t, db, tenantUUID, "")
	handler, _ := newEditHandler(t, db, tenantUUID)
	response := editBundleRequest(t, handler, http.MethodGet, scriptbundle.ScriptBundlePayload{}, 0, http.StatusOK)
	var payload scriptbundle.ScriptBundlePayload
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Files) != 2 || payload.Files[0].Path != "scripts/main.star" || payload.Files[1].Path != "scripts/shared.star" {
		t.Fatalf("GET did not return the visible complete bundle: %+v", payload)
	}
	generation := testScriptGeneration(t, db, tenantUUID)
	if response.Header().Get("ETag") != scriptbundleapi.GenerationETag(generation) {
		t.Fatalf("GET ETag=%q", response.Header().Get("ETag"))
	}
	payload.Files[1].Content = "value = 2\n"
	// A custom manifest must survive GET and later edits, not be reset to defaults.
	payload.Manifest.Scripts.Root = "custom"
	for i := range payload.Files {
		payload.Files[i].Path = strings.Replace(payload.Files[i].Path, "scripts/", "custom/", 1)
	}
	editBundleRequest(t, handler, http.MethodPut, payload, generation, http.StatusOK)
	snapshot, currentGeneration, err := db.ReadBundlePayload(ctx, tenantUUID)
	if err != nil || currentGeneration != generation+1 || !reflect.DeepEqual(snapshot, payload) {
		t.Fatalf("activated payload=%+v generation=%d error=%v", snapshot, currentGeneration, err)
	}
	for _, files := range [][]scriptbundle.ScriptBundleFile{
		{{Path: "custom/main.star", Content: payload.Files[0].Content}},
		{{Path: "custom/main.star", Content: payload.Files[0].Content}, {Path: "custom/shared.star", Content: "other = 2\n"}},
		{{Path: "custom/main.star", Content: "undefined_module.call()\n"}, payload.Files[1]},
	} {
		invalid := payload
		invalid.Files = files
		editBundleRequest(t, handler, http.MethodPut, invalid, currentGeneration, http.StatusUnprocessableEntity)
		after, afterGeneration, readErr := db.ReadBundlePayload(ctx, tenantUUID)
		if readErr != nil || !reflect.DeepEqual(snapshot, after) || afterGeneration != currentGeneration {
			t.Fatalf("invalid edit changed the bundle: generation=%d error=%v", afterGeneration, readErr)
		}
	}
	if _, err = db.AddNewScript(ctx, "legacy.star", "x = 1\n", "test"); !errors.Is(err, store.ErrScriptsManaged) {
		t.Fatalf("legacy write=%v", err)
	}
	editBundleRequest(t, handler, http.MethodPut, payload, currentGeneration, http.StatusOK)
	editBundleRequest(t, handler, http.MethodPut, payload, generation, http.StatusPreconditionFailed)
	payload.Files = payload.Files[1:]
	editBundleRequest(t, handler, http.MethodPut, payload, currentGeneration, http.StatusOK)
	remaining, lastGeneration, err := db.ReadBundlePayload(ctx, tenantUUID)
	if err != nil || !reflect.DeepEqual(remaining, payload) {
		t.Fatalf("deleted payload=%+v error=%v", remaining, err)
	}
	payload.Files = nil
	editBundleRequest(t, handler, http.MethodPut, payload, lastGeneration, http.StatusUnprocessableEntity)
	if testScriptGeneration(t, db, tenantUUID) != lastGeneration {
		t.Fatal("last-script deletion changed state")
	}
}

func TestScriptBundleEditFirstWrite(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		db := newTestStore(t)
		id := uuid.New()
		insertTestTenant(t, db, id)
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), id.String())
		if legacy {
			for _, name := range []string{"keep.star", "remove.star"} {
				if _, err := db.AddNewScript(ctx, name, "x = 1\n", "test"); err != nil {
					t.Fatal(err)
				}
			}
		}
		before, generation, err := db.ReadBundlePayload(ctx, id)
		if err != nil || before.Files == nil || (!legacy && len(before.Files) != 0) {
			t.Fatalf("unconfigured tenant read=%+v error=%v", before, err)
		}
		setActiveTestConfig(t, db, id, "")
		handler, _ := newEditHandler(t, db, id)
		before.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/keep.star", Content: "x = 1\n"}}
		editBundleRequest(t, handler, http.MethodPut, before, generation, http.StatusOK)
		after, _, err := db.ReadBundlePayload(ctx, id)
		if err != nil || !reflect.DeepEqual(before, after) {
			t.Fatalf("first write=%+v error=%v", after, err)
		}
	}
}

func TestScriptBundleUIAndCIShareState(t *testing.T) {
	db := newTestStore(t)
	id := uuid.New()
	insertTestTenant(t, db, id)
	setActiveTestConfig(t, db, id, "")
	handler, engine := newEditHandler(t, db, id)
	payload, _, err := db.ReadBundlePayload(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	payload.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/ci.star", Content: "value = 1\n"}, {Path: "scripts/scratch.star", Content: "scratch = 1\n"}}
	editBundleRequest(t, handler, http.MethodPut, payload, 0, http.StatusOK)
	ci := payload
	ci.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/ci.star", Content: "value = 2\n"}}
	actor := scriptbundlerelease.Actor{Issuer: "test", Subject: "uploader"}
	deployment, err := engine.Deploy(t.Context(), id, ci, 1, actor)
	if err != nil || deployment.Generation != 2 {
		t.Fatalf("CI deployment=%+v error=%v", deployment, err)
	}
	// The UI's older complete snapshot must not overwrite the newer CI change.
	editBundleRequest(t, handler, http.MethodPut, payload, 1, http.StatusPreconditionFailed)
	fresh, generation, err := db.ReadBundlePayload(t.Context(), id)
	if err != nil || len(fresh.Files) != 2 || fresh.Files[0].Content != "value = 2\n" || fresh.Files[1].Content != "scratch = 1\n" {
		t.Fatalf("CI failed to preserve the UI script: %+v, %v", fresh, err)
	}
	fresh.Files[1].Content = "scratch = 2\n"
	editBundleRequest(t, handler, http.MethodPut, fresh, generation, http.StatusOK)
	updated, generation, err := db.ReadBundlePayload(t.Context(), id)
	if err != nil || !reflect.DeepEqual(updated, fresh) {
		t.Fatalf("UI lost the CI update: %+v, %v", updated, err)
	}
	// Identical CI retries remain no-ops, even though their token is older.
	if deployment, err = engine.Deploy(t.Context(), id, ci, 1, actor); err != nil || deployment.Outcome != scriptbundlerelease.OutcomeAlreadyActive {
		t.Fatalf("CI retry=%+v error=%v", deployment, err)
	}
	fresh.Files = fresh.Files[:1]
	editBundleRequest(t, handler, http.MethodPut, fresh, generation, http.StatusOK)
	after, _, err := db.ReadBundlePayload(t.Context(), id)
	if err != nil || !reflect.DeepEqual(after, fresh) {
		t.Fatalf("UI omission did not delete the script: %+v, %v", after, err)
	}
}

func TestReadBundlePayloadManifestAndInvalidSource(t *testing.T) {
	db := newTestStore(t)
	id := uuid.New()
	insertTestTenant(t, db, id)
	configID := setActiveTestConfig(t, db, id, "")
	write := releaseWrite(id, 0, configID, []scriptbundlerelease.ScriptWrite{{ID: uuid.New(), Name: "broken.star", Contents: "undefined_module.call()\n"}}, nil, nil)
	manifest := scriptbundle.ScriptBundleManifest{SchemaVersion: 1, Scripts: scriptbundle.ScriptSelection{Root: "custom"}, Compatibility: scriptbundle.ScriptBundleCompatibility{RequiredModules: []string{"workflows"}}}
	var err error
	write.Manifest, err = json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ActivateBundleRelease(t.Context(), write); err != nil {
		t.Fatal(err)
	}
	payload, generation, err := db.ReadBundlePayload(t.Context(), id)
	if err != nil || generation != 1 || !reflect.DeepEqual(payload.Manifest, manifest) || len(payload.Files) != 1 || payload.Files[0].Path != "custom/broken.star" || payload.Files[0].Content != write.Scripts[0].Contents {
		t.Fatalf("read payload=%+v generation=%d error=%v", payload, generation, err)
	}
	if _, _, err = db.ReadBundlePayload(t.Context(), uuid.New()); !errors.Is(err, tenantstore.ErrTenantNotFound) {
		t.Fatalf("unknown tenant=%v", err)
	}
}

func TestReadBundlePayloadLimits(t *testing.T) {
	for _, tc := range []struct {
		name         string
		count, bytes int
	}{
		{"count", scriptbundle.MaxScriptCount + 1, 1},
		{"individual", 1, scriptbundle.MaxScriptBytes + 1},
		{"total", scriptbundle.MaxBundleScriptBytes/scriptbundle.MaxScriptBytes + 1, scriptbundle.MaxScriptBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestStore(t)
			id := uuid.New()
			insertTestTenant(t, db, id)
			_, err := db.Pool().Exec(t.Context(), `
				INSERT INTO scripts (id, tenant_uuid, name, contents, created_by)
				SELECT gen_random_uuid(), @tenant_uuid, 'script-' || i || '.star',
				       repeat('x', @bytes), 'test'
				FROM generate_series(1, @count) AS i`,
				pgx.NamedArgs{"tenant_uuid": id, "count": tc.count, "bytes": tc.bytes})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = db.ReadBundlePayload(t.Context(), id); !errors.Is(err, scriptbundlerelease.ErrInvalidBundle) {
				t.Fatalf("limit error=%v", err)
			}
		})
	}
}

// Pause only after materialization, before the authoritative locked checks.
type pausedEditStore struct {
	*pgxstore.PGXStore
	prepared chan scriptbundlerelease.ReleaseWrite
	proceed  chan struct{}
}

func (p *pausedEditStore) ActivateBundleRelease(ctx context.Context, write scriptbundlerelease.ReleaseWrite) (scriptbundlerelease.Deployment, error) {
	select {
	case p.prepared <- write:
	case <-ctx.Done():
		return scriptbundlerelease.Deployment{}, ctx.Err()
	}
	select {
	case <-p.proceed:
	case <-ctx.Done():
		return scriptbundlerelease.Deployment{}, ctx.Err()
	}
	return p.PGXStore.ActivateBundleRelease(ctx, write)
}

func TestScriptBundleEditConcurrentWrites(t *testing.T) {
	for _, withCI := range []bool{false, true} {
		db := newTestStore(t)
		id := uuid.New()
		insertTestTenant(t, db, id)
		setActiveTestConfig(t, db, id, "")
		paused := &pausedEditStore{PGXStore: db, prepared: make(chan scriptbundlerelease.ReleaseWrite, 2), proceed: make(chan struct{})}
		engine := scriptbundlerelease.New(paused, editRuntime(t))
		payload, _, err := db.ReadBundlePayload(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		results := make(chan error, 2)
		for i := range 2 {
			candidate := payload
			candidate.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/same.star", Content: "value = 1\n"}}
			deploy := engine.DeployEdit
			if i == 1 && withCI {
				deploy = engine.Deploy
				candidate.Files[0].Content = "value = 2\n"
			}
			go func() {
				_, err := deploy(t.Context(), id, candidate, 0, scriptbundlerelease.Actor{Issuer: "test", Subject: "editor"})
				results <- err
			}()
		}
		for range 2 {
			select {
			case <-paused.prepared:
			case err := <-results:
				t.Fatalf("stopped before activation: %v", err)
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
		}
		close(paused.proceed)
		success, stale := 0, 0
		for range 2 {
			if err := <-results; err == nil {
				success++
			} else if errors.Is(err, scriptbundlerelease.ErrStaleGeneration) {
				stale++
			} else {
				t.Fatal(err)
			}
		}
		if success != 1 || stale != 1 || testScriptGeneration(t, db, id) != 1 {
			t.Fatalf("withCI=%t success=%d stale=%d", withCI, success, stale)
		}
	}
}

func TestScriptBundleEditConfigChangeAfterValidation(t *testing.T) {
	db := newTestStore(t)
	id := uuid.New()
	insertTestTenant(t, db, id)
	setActiveTestConfig(t, db, id, "")
	paused := &pausedEditStore{PGXStore: db, prepared: make(chan scriptbundlerelease.ReleaseWrite, 1), proceed: make(chan struct{})}
	engine := scriptbundlerelease.New(paused, editRuntime(t))
	payload, _, err := db.ReadBundlePayload(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	payload.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/example.star", Content: "value = 1\n"}}
	result := make(chan error, 1)
	go func() {
		_, err := engine.DeployEdit(t.Context(), id, payload, 0, scriptbundlerelease.Actor{Issuer: "test", Subject: "editor"})
		result <- err
	}()
	select {
	case <-paused.prepared:
	case err := <-result:
		t.Fatalf("stopped before activation: %v", err)
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	setActiveTestConfig(t, db, id, "# changed runtime configuration\n")
	close(paused.proceed)
	if err := <-result; !errors.Is(err, scriptbundlerelease.ErrStaleGeneration) || testScriptGeneration(t, db, id) != 0 {
		t.Fatalf("config race=%v", err)
	}
}
