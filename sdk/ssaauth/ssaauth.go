// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package ssaauth mints and caches Starfleet Service Account (SSA) OAuth2
// tokens using the client-credentials grant.
//
// A TokenSource is scoped to one (client, scope) pair. The same SSA client
// used with two different scopes must have two TokenSources, because the
// scopes yield distinct tokens that must not share a cache entry.
//
// The HTTP client used for the token call is built here and cannot be
// supplied by the caller: the client secret travels on that connection as
// HTTP Basic credentials, so it must never ride a transport that a caller has
// loosened for some unrelated endpoint.
package ssaauth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// refreshLead is how long before expiry a cached token is re-minted. It
// collapses to half the lifetime for shorter-lived tokens, which would
// otherwise be stale the moment they are minted.
const refreshLead = 30 * time.Second

const defaultRequestTimeout = 30 * time.Second

// ErrEmptyClientSecret lets callers report a configuration error without disclosing the secret file path.
var ErrEmptyClientSecret = errors.New("client secret file is empty")

// Config describes a single SSA client-credentials identity.
type Config struct {
	// TokenURL is the OAuth2 client-credentials token endpoint.
	TokenURL string

	// ClientID is the SSA client identifier.
	ClientID string

	// ClientSecret is the secret held inline. Frozen at construction, so a
	// rotated credential is only picked up on process restart. Prefer
	// ClientSecretPath.
	ClientSecret string

	// ClientSecretPath is a file holding the secret. The file is re-read on
	// every mint, so credential rotation is picked up without a restart.
	ClientSecretPath string

	// Scope is the requested OAuth2 scope.
	Scope string

	// RequestTimeout bounds the token HTTP call. Defaults to 30s.
	RequestTimeout time.Duration

	// RejectRedirects keeps Basic credentials on the configured token endpoint.
	RejectRedirects bool
}

// Validate reports whether the config can mint tokens. Exactly one of
// ClientSecret and ClientSecretPath must be set: silently preferring one over
// the other hides a misconfigured deployment until the token call fails.
func (c Config) Validate() error {
	if c.TokenURL == "" {
		return errors.New("token_url is required")
	}
	if c.ClientID == "" {
		return errors.New("client_id is required")
	}
	if c.Scope == "" {
		return errors.New("scope is required")
	}
	if c.ClientSecret != "" && c.ClientSecretPath != "" {
		return errors.New("set exactly one of client_secret and client_secret_path, not both")
	}
	if c.ClientSecret == "" && c.ClientSecretPath == "" {
		return errors.New("one of client_secret or client_secret_path is required")
	}
	return nil
}

// TokenSource mints and caches an SSA access token for one (client, scope).
type TokenSource struct {
	cfg        Config
	httpClient *http.Client

	mu           sync.Mutex
	token        string
	tokenRefresh time.Time
}

// NewTokenSource validates cfg and returns a TokenSource. No network call is
// made until the first Token.
func NewTokenSource(cfg Config) (*TokenSource, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}

	httpClient := &http.Client{Timeout: timeout}
	if cfg.RejectRedirects {
		httpClient.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}
	return &TokenSource{cfg: cfg, httpClient: httpClient}, nil
}

// Token returns a cached access token, minting a new one when the cache is
// empty or within refreshLead of expiry. The grant is rebuilt per mint
// because the secret may have rotated on disk since the last one.
func (t *TokenSource) Token(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.token != "" && time.Now().Before(t.tokenRefresh) {
		return t.token, nil
	}

	secret, err := t.clientSecret()
	if err != nil {
		return "", err
	}

	grant := clientcredentials.Config{
		ClientID:     t.cfg.ClientID,
		ClientSecret: secret,
		TokenURL:     t.cfg.TokenURL,
		Scopes:       []string{t.cfg.Scope},
		// Named so the library skips its probe, which mints twice on first use.
		AuthStyle: oauth2.AuthStyleInHeader,
	}

	tok, err := grant.Token(context.WithValue(ctx, oauth2.HTTPClient, t.httpClient))
	if err != nil {
		// Truncated: the library embeds the response body verbatim, and a
		// misrouted token URL answers with a whole HTML page.
		return "", fmt.Errorf("ssa token mint: %.256w", err)
	}
	if tok.AccessToken == "" {
		return "", errors.New("ssa returned empty access_token")
	}
	// A zero Expiry is the library's "never expires", which would pin a stale
	// token in the cache forever.
	ttl := time.Until(tok.Expiry)
	if tok.Expiry.IsZero() || ttl <= 0 {
		return "", fmt.Errorf("ssa returned a token expiring at %v", tok.Expiry)
	}

	t.token = tok.AccessToken
	t.tokenRefresh = time.Now().Add(ttl - min(refreshLead, ttl/2))
	return t.token, nil
}

func (t *TokenSource) clientSecret() (string, error) {
	if t.cfg.ClientSecretPath == "" {
		return t.cfg.ClientSecret, nil
	}
	secret, err := os.ReadFile(t.cfg.ClientSecretPath)
	if err != nil {
		return "", fmt.Errorf("read client secret at %s: %w", t.cfg.ClientSecretPath, err)
	}
	trimmed := strings.TrimSpace(string(secret))
	if trimmed == "" {
		return "", ErrEmptyClientSecret
	}
	return trimmed, nil
}
