// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package launchlayer connects tenant workflows to LaunchLayer's Compute API.
package launchlayer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"golang.org/x/oauth2"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ssaauth"
)

const (
	maxResponseBytes   = 8 << 20
	httpRequestTimeout = 30 * time.Second
)

var operationIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)

type tokenSource interface {
	Token(context.Context) (string, error)
}

type client struct {
	config profileConfig
	http   *http.Client
	tokens tokenSource
}

func newClient(config profileConfig, tokens tokenSource) *client {
	return &client{
		config: config,
		tokens: tokens,
		http: &http.Client{
			Timeout: httpRequestTimeout,
			// Keep the bearer token scoped to the configured gateway.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

type instanceArgs struct {
	InstanceID string
}

type resolveInstanceArgs struct {
	Serial    string
	MachineID string
}

type operationArgs struct {
	InstanceID  string
	OperationID string
}

type submitArgs struct {
	Operation operationArgs
	Request   operationRequest
}

type operationRequest struct {
	Action string `json:"action"`
	Reason string `json:"reason,omitempty"`
}

type instanceResponse struct {
	Instance
	Owner struct {
		OrgID string `json:"org_id"`
	} `json:"owner"`
}

func (c *client) getInstance(ctx context.Context, args instanceArgs) (*Instance, error) {
	path, err := instancePath(args.InstanceID)
	if err != nil {
		return nil, invalidRequest(err)
	}
	var result instanceResponse
	if err := c.request(ctx, http.MethodGet, path, nil, nil, &result); err != nil {
		return nil, err
	}
	if result.InstanceID != args.InstanceID || result.Status == "" {
		return nil, errors.New("LaunchLayer returned an invalid instance response")
	}
	if result.Owner.OrgID != c.config.OrgID {
		return nil, invalidRequest(errors.New("LaunchLayer instance organization does not match the worker profile"))
	}
	return &result.Instance, nil
}

func (c *client) resolveInstance(ctx context.Context, args resolveInstanceArgs) (*Instance, error) {
	serial := strings.TrimSpace(args.Serial)
	machineID := strings.TrimSpace(args.MachineID)
	if (serial == "") == (machineID == "") {
		return nil, invalidRequest(errors.New("provide exactly one of serial or machine_id"))
	}
	var result struct {
		Instances []instanceResponse `json:"instances"`
	}
	query := url.Values{"org_id": {c.config.OrgID}}
	if err := c.request(ctx, http.MethodGet, "/v1/instances", query, nil, &result); err != nil {
		return nil, err
	}
	var match *Instance
	for i := range result.Instances {
		instance := &result.Instances[i]
		if instance.Status == "TERMINATED" {
			continue
		}
		if (serial != "" && instance.Serial != serial) || (machineID != "" && instance.MachineID != machineID) {
			continue
		}
		if match != nil {
			return nil, invalidRequest(errors.New("multiple LaunchLayer instances match the hardware identifier"))
		}
		if instance.Owner.OrgID != c.config.OrgID {
			return nil, invalidRequest(errors.New("LaunchLayer instance organization does not match the worker profile"))
		}
		match = &instance.Instance
	}
	if match == nil {
		return nil, invalidRequest(errors.New("no LaunchLayer instance matches the hardware identifier"))
	}
	if match.InstanceID == "" || match.Status == "" {
		return nil, errors.New("LaunchLayer returned an incomplete matching instance")
	}
	if match.Status == "TERMINATING" {
		return nil, invalidRequest(errors.New("the matching LaunchLayer instance is terminating"))
	}
	return match, nil
}

func (c *client) getOperation(ctx context.Context, args operationArgs) (*Operation, error) {
	return c.operation(ctx, http.MethodGet, args, nil)
}

func (c *client) submitOperation(ctx context.Context, args submitArgs) (*Operation, error) {
	if err := args.Request.validate(); err != nil {
		return nil, invalidRequest(err)
	}
	body, err := json.Marshal(args.Request)
	if err != nil {
		return nil, fmt.Errorf("encode LaunchLayer lifecycle request: %w", err)
	}
	return c.operation(ctx, http.MethodPut, args.Operation, body)
}

func (args operationRequest) validate() error {
	if len(args.Reason) > 1024 {
		return errors.New("reason must be at most 1024 bytes")
	}
	switch args.Action {
	case "RESTART":
		return nil
	case "POWER_CYCLE":
		if strings.TrimSpace(args.Reason) == "" {
			return errors.New("POWER_CYCLE requires a reason")
		}
	default:
		return errors.New("unsupported LaunchLayer breakfix action")
	}
	return nil
}

func (c *client) operation(ctx context.Context, method string, args operationArgs, body []byte) (*Operation, error) {
	path, err := instancePath(args.InstanceID)
	if err != nil {
		return nil, invalidRequest(err)
	}
	if !operationIDPattern.MatchString(args.OperationID) {
		return nil, invalidRequest(errors.New("operation_id must be 1 to 128 ASCII letters, digits, underscores or hyphens and start with a letter or digit"))
	}
	path += "/operations/" + args.OperationID

	var result Operation
	query := url.Values{"org_id": {c.config.OrgID}}
	if err := c.request(ctx, method, path, query, body, &result); err != nil {
		return nil, err
	}
	if result.InstanceID != args.InstanceID || result.OperationID != args.OperationID || result.Status == "" {
		return nil, errors.New("LaunchLayer returned an invalid lifecycle operation response")
	}
	return &result, nil
}

func instancePath(id string) (string, error) {
	if strings.TrimSpace(id) == "" || id == "." || id == ".." || strings.Contains(id, "/") {
		return "", errors.New("instance_id must be a non-empty instance identifier")
	}
	return "/v1/instances/" + url.PathEscape(id), nil
}

func invalidRequest(err error) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), "LaunchLayerInvalidRequest", err)
}

func tokenAcquisitionError(err error) error {
	// Preserve only safe categories and status codes. OAuth errors can include the response body.
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("LaunchLayer SSA exchange timed out: %w", context.DeadlineExceeded)
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return temporal.NewNonRetryableApplicationError("LaunchLayer SSA client secret file could not be read", "LaunchLayerSSAConfiguration", nil)
	}
	var oauthErr *oauth2.RetrieveError
	if errors.As(err, &oauthErr) && oauthErr.Response != nil {
		status := oauthErr.Response.StatusCode
		message := fmt.Sprintf("LaunchLayer SSA token endpoint returned HTTP %d", status)
		if isRetryableHTTPStatus(status) ||
			oauthErr.ErrorCode == "temporarily_unavailable" || oauthErr.ErrorCode == "server_error" {
			return errors.New(message)
		}
		return temporal.NewNonRetryableApplicationError(message, "LaunchLayerSSATokenRejected", nil)
	}
	if errors.Is(err, ssaauth.ErrEmptyClientSecret) {
		return temporal.NewNonRetryableApplicationError("LaunchLayer SSA client secret file is empty", "LaunchLayerSSAConfiguration", nil)
	}
	return errors.New("LaunchLayer SSA exchange failed before an access token was obtained")
}

func isRetryableHTTPStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

func (c *client) request(ctx context.Context, method, path string, query url.Values, body []byte, result any) error {
	endpoint := strings.TrimRight(c.config.BaseURL, "/") + path
	if encoded := query.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build LaunchLayer request: %w", err)
	}
	token, err := c.tokens.Token(ctx)
	if err != nil {
		return tokenAcquisitionError(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("send LaunchLayer %s request: %w", method, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && (method != http.MethodPut || resp.StatusCode != http.StatusAccepted) {
		var problem struct {
			ErrorCode string `json:"error_code"`
		}
		// Gateways can return non-JSON errors. Preserve the HTTP status in either case.
		_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&problem)
		message := fmt.Sprintf("LaunchLayer %s request returned HTTP %d", method, resp.StatusCode)
		if problem.ErrorCode != "" {
			message += fmt.Sprintf(" (%q)", problem.ErrorCode)
		}
		if problem.ErrorCode == "operations_disabled" || !isRetryableHTTPStatus(resp.StatusCode) {
			return temporal.NewNonRetryableApplicationError(message, "LaunchLayerRequestRejected", nil)
		}
		return errors.New(message)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read LaunchLayer response: %w", err)
	}
	if len(data) > maxResponseBytes {
		return errors.New("LaunchLayer response exceeds the size limit")
	}
	if err := json.Unmarshal(data, result); err != nil {
		return fmt.Errorf("decode LaunchLayer response: %w", err)
	}
	return nil
}

func isLoopback(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}
