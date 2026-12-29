// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestWorkerProfilesBindToExecutionTenant(t *testing.T) {
	first := uuid.MustParse("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa")
	second := uuid.MustParse("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb")
	for prefix, values := range map[string]map[string]string{
		"MAESTRO_LAUNCHLAYER_AAAAAAAA_AAAA_4AAA_AAAA_AAAAAAAAAAAA_": {
			"BASE_URL": "https://one.example.test", "ORG_ID": "first",
			"SSA_TOKEN_URL": "https://identity.example.test/token", "CLIENT_ID": "first",
			"CLIENT_SECRET": "test-secret", "SCOPE": "test-scope",
		},
		"MAESTRO_LAUNCHLAYER_BBBBBBBB_BBBB_4BBB_BBBB_BBBBBBBBBBBB_": {
			"BASE_URL": "https://two.example.test", "ORG_ID": "second",
			"SSA_TOKEN_URL": "https://identity.example.test/token", "CLIENT_ID": "second",
			"CLIENT_SECRET_PATH": "/mounted/second", "SCOPE": "test-scope",
		},
	} {
		for name, value := range values {
			t.Setenv(prefix+name, value)
		}
	}
	registry := &profileRegistry{clients: make(map[uuid.UUID]*client)}
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)

	for _, test := range []struct {
		name     string
		tenant   string
		wantOrg  string
		wantBase string
	}{
		{"first tenant", first.String(), "first", "https://one.example.test"},
		{"second tenant", second.String(), "second", "https://two.example.test"},
		{"missing tenant", "", "", ""},
		{"unknown tenant", uuid.NewString(), "", ""},
		{"invalid tenant", "invalid", "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), test.tenant)
			ctx = tenantcontext.WithTenantIDInContext(ctx, test.name)
			api, err := registry.resolve(ctx, executor)
			if test.wantOrg == "" {
				var appErr *temporal.ApplicationError
				if api != nil || !errors.As(err, &appErr) || !appErr.NonRetryable() {
					t.Fatalf("resolve() = %v, %v, want no client and a non-retryable error", api != nil, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if api.config.OrgID != test.wantOrg || api.config.BaseURL != test.wantBase {
				t.Fatalf("profile = %s, %s, want %s, %s", api.config.OrgID, api.config.BaseURL, test.wantOrg, test.wantBase)
			}
		})
	}
}

func TestTenantConfigCannotOverrideWorkerProfile(t *testing.T) {
	if _, err := modules.ParseModuleInput(ModuleName, json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"base_url", "org_id", "ssa_token_url", "client_id", "client_secret", "client_secret_path", "scope"} {
		raw, err := json.Marshal(map[string]string{field: "override"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := modules.ParseModuleInput(ModuleName, raw); err == nil {
			t.Errorf("tenant config accepted worker setting %s", field)
		}
	}
}

func TestSSATokenRedirectIsNotFollowed(t *testing.T) {
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("SSA client followed a token endpoint redirect")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(redirectTarget.Close)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			t.Errorf("unexpected Compute request: %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		http.Redirect(w, r, redirectTarget.URL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("test-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	api, err := clientForProfile(profileConfig{
		BaseURL: server.URL, OrgID: "test-org", SSATokenURL: server.URL + "/token",
		ClientID: "test-client", ClientSecretPath: path, Scope: "test-scope",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = api.getInstance(t.Context(), instanceArgs{InstanceID: "test-instance"})
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Message() != "LaunchLayer SSA token endpoint returned HTTP 307" {
		t.Fatalf("getInstance() error = %v, want rejected SSA redirect", err)
	}
}
