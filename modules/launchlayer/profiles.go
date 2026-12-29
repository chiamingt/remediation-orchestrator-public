// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ssaauth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type profileConfig struct {
	BaseURL          string
	OrgID            string
	SSATokenURL      string
	ClientID         string
	ClientSecret     string
	ClientSecretPath string
	Scope            string
}

func (config profileConfig) validate() error {
	if err := validateEndpoint("base_url", config.BaseURL); err != nil {
		return err
	}
	if err := validateEndpoint("ssa_token_url", config.SSATokenURL); err != nil {
		return err
	}
	if strings.TrimSpace(config.OrgID) == "" {
		return errors.New("org_id is required")
	}
	return config.ssaConfig().Validate()
}

func validateEndpoint(name, raw string) error {
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil ||
		strings.ContainsAny(raw, "?#") {
		return fmt.Errorf("%s must be an absolute URL without credentials, a query, or a fragment", name)
	}
	if endpoint.Scheme != "https" && (endpoint.Scheme != "http" || !isLoopback(endpoint.Hostname())) {
		return fmt.Errorf("%s must use HTTPS except for loopback HTTP tests", name)
	}
	return nil
}

func (config profileConfig) ssaConfig() ssaauth.Config {
	return ssaauth.Config{
		TokenURL: config.SSATokenURL, ClientID: config.ClientID, ClientSecretPath: config.ClientSecretPath,
		ClientSecret: config.ClientSecret, Scope: config.Scope, RequestTimeout: httpRequestTimeout, RejectRedirects: true,
	}
}

type resolveClient func(context.Context) (*client, error)

type profileRegistry struct {
	mu      sync.Mutex
	clients map[uuid.UUID]*client
}

// Share token caches across activity registrations and tenant config rebuilds.
var configuredClients = &profileRegistry{clients: make(map[uuid.UUID]*client)}

func profileEnvPrefix(tenantUUID uuid.UUID) string {
	return "MAESTRO_LAUNCHLAYER_" + strings.ToUpper(strings.ReplaceAll(tenantUUID.String(), "-", "_")) + "_"
}

func profileFromEnvironment(tenantUUID uuid.UUID) profileConfig {
	prefix := profileEnvPrefix(tenantUUID)
	return profileConfig{
		BaseURL:          os.Getenv(prefix + "BASE_URL"),
		OrgID:            os.Getenv(prefix + "ORG_ID"),
		SSATokenURL:      os.Getenv(prefix + "SSA_TOKEN_URL"),
		ClientID:         os.Getenv(prefix + "CLIENT_ID"),
		ClientSecret:     os.Getenv(prefix + "CLIENT_SECRET"),
		ClientSecretPath: os.Getenv(prefix + "CLIENT_SECRET_PATH"),
		Scope:            os.Getenv(prefix + "SCOPE"),
	}
}

func clientForProfile(config profileConfig) (*client, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	tokens, err := ssaauth.NewTokenSource(config.ssaConfig())
	if err != nil {
		return nil, fmt.Errorf("configure LaunchLayer SSA: %w", err)
	}
	return newClient(config, tokens), nil
}

func (registry *profileRegistry) resolve(ctx context.Context, executor *workflowexec.TenantExecutor) (*client, error) {
	tenantIdentity, err := executor.ResolveIdentity(ctx)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("LaunchLayer requires a valid execution tenant", "LaunchLayerProfileConfiguration", nil)
	}
	tenantUUID, err := uuid.Parse(tenantIdentity.TenantUUID)
	if err != nil || tenantUUID == uuid.Nil {
		return nil, temporal.NewNonRetryableApplicationError("LaunchLayer requires an execution tenant UUID", "LaunchLayerProfileConfiguration", nil)
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	if api, ok := registry.clients[tenantUUID]; ok {
		return api, nil
	}
	api, err := clientForProfile(profileFromEnvironment(tenantUUID))
	if err != nil {
		message := fmt.Sprintf("invalid LaunchLayer worker profile for tenant %s: %v", tenantUUID, err)
		return nil, temporal.NewNonRetryableApplicationError(message, "LaunchLayerProfileConfiguration", nil)
	}
	registry.clients[tenantUUID] = api
	return api, nil
}

func withClient[I, O any](resolve resolveClient, call func(*client, context.Context, I) (*O, error)) func(context.Context, I) (*O, error) {
	return func(ctx context.Context, args I) (*O, error) {
		api, err := resolve(ctx)
		if err != nil {
			return nil, err
		}
		return call(api, ctx, args)
	}
}
