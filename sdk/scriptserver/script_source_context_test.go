// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type cancelNestedScriptStore struct {
	store.Store
	cancel context.CancelFunc
}

func (s *cancelNestedScriptStore) GetLatestVersionOfScript(ctx context.Context, name string) (*scriptrt.Script, error) {
	if name == "repair.star" {
		s.cancel()
	}
	return s.Store.GetLatestVersionOfScript(ctx, name)
}

func TestScriptUploadsPreserveTenantContext(t *testing.T) {
	for _, conflict := range []string{"default", "other"} {
		t.Run(conflict, func(t *testing.T) {
			ctx, db, rt, verification := setupScriptSourceContextTest(t)
			conflictTenant := tenant.DefaultTenantUUID
			if conflict == "other" {
				conflictTenant = uuid.New()
				insertScriptSourceTestTenant(t, db, conflictTenant)
			}
			conflictCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), conflictTenant.String())
			if _, err := db.WriteScriptsAtomically(conflictCtx, []store.ScriptWrite{
				{ScriptName: "repair.star", ScriptContents: "unrelated_value = True\n"},
			}, store.DefaultUser); err != nil {
				t.Fatal(err)
			}

			recorder := httptest.NewRecorder()
			newScriptSourceContextMux(t, db, rt).ServeHTTP(recorder, scriptSourceUploadRequest(ctx))
			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
			}
			root, err := db.GetLatestVersionOfScript(ctx, "root.star")
			if err != nil {
				t.Fatal(err)
			}
			edges, err := db.GetScriptDependencies(ctx, root.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(edges) != 1 || edges[0].Name != "verification.star" || edges[0].DependencyScriptID != verification.ID {
				t.Fatalf("saved dependencies = %+v, want verification.star pinned to %s", edges, verification.ID)
			}
			session, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, rt, db, root)
			if err != nil {
				t.Fatal(err)
			}
			result, err := session.GetGlobal("result")
			if err != nil || result == nil || result.String() != `"tenant-result"` {
				t.Fatalf("saved script result = %v, %v; want tenant-result", result, err)
			}
		})
	}
}

func TestScriptUploadsStopOnCanceledDependencyLookup(t *testing.T) {
	ctx, db, rt, _ := setupScriptSourceContextTest(t)
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	scriptStore := &cancelNestedScriptStore{Store: db, cancel: cancel}
	recorder := httptest.NewRecorder()
	newScriptSourceContextMux(t, scriptStore, rt).ServeHTTP(recorder, scriptSourceUploadRequest(requestCtx))
	if recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), context.Canceled.Error()) {
		t.Fatalf("status = %d, body = %q; want canceled validation with status %d", recorder.Code, recorder.Body.String(), http.StatusBadRequest)
	}
	if _, err := db.GetLatestVersionOfScript(ctx, "root.star"); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("saved root lookup error = %v, want ErrRowNotFound", err)
	}
}

func setupScriptSourceContextTest(t *testing.T) (context.Context, *pgxstore.PGXStore, *scriptrt.Runtime, *scriptrt.Script) {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	pool := dbtest.NewMaestroTestDB(t)
	db, cleanup, err := pgxstore.NewPGXStore(t.Context(), pool.Config().ConnString(), rt, slogt.New(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	activeTenant := uuid.New()
	insertScriptSourceTestTenant(t, db, activeTenant)
	insertScriptSourceTestTenant(t, db, tenant.DefaultTenantUUID)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), activeTenant.String())
	scripts, err := db.WriteScriptsAtomically(ctx, []store.ScriptWrite{
		{ScriptName: "repair.star", ScriptContents: "def tenant_value():\n    return \"tenant-result\"\n"},
		{
			ScriptName:      "verification.star",
			ScriptContents:  "load(\"repair.star\", \"tenant_value\")\ndef verify():\n    return tenant_value()\n",
			DependencyEdges: []scriptrt.DependencyEdge{{Name: "repair.star"}},
		},
	}, store.DefaultUser)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, db, rt, scripts[1]
}

func insertScriptSourceTestTenant(t *testing.T, db *pgxstore.PGXStore, id uuid.UUID) {
	t.Helper()
	_, err := db.Pool().Exec(t.Context(), `INSERT INTO tenants (uuid, id, status)
		VALUES (@uuid, @id, 'active') ON CONFLICT (uuid) DO NOTHING`,
		pgx.NamedArgs{"uuid": id, "id": "test-" + id.String()})
	if err != nil {
		t.Fatal(err)
	}
}

func newScriptSourceContextMux(t *testing.T, scriptStore store.Store, rt *scriptrt.Runtime) *http.ServeMux {
	t.Helper()
	maestro := core.New(scriptStore, rt, worker.NewMockWorker(), nil, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	server, err := NewScriptServer(slogt.New(t), "", "", maestro,
		func(context.Context, string, tenant.ConfigRef) (string, error) { return "", nil },
		func(string) (*scriptrt.Runtime, error) { return rt, nil })
	if err != nil {
		t.Fatal(err)
	}
	return testScriptServerMux(server)
}

func scriptSourceUploadRequest(ctx context.Context) *http.Request {
	const contents = "load(\"verification.star\", \"verify\")\nresult = verify()\n"
	return httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/script/root.star", strings.NewReader(contents))
}
