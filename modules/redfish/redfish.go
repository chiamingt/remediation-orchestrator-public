// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redfish

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/stmcginnis/gofish"
	"github.com/stmcginnis/gofish/redfish"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// CredentialProvider resolves the BMC password for a given BMC MAC address.
type CredentialProvider interface {
	GetPassword(ctx context.Context, bmcMAC string) (string, error)
}

// staticCredentialProvider returns a single password for all BMC targets.
type staticCredentialProvider struct {
	password string
}

func (p *staticCredentialProvider) GetPassword(_ context.Context, _ string) (string, error) {
	return p.password, nil
}

type ModuleConfig struct {
	Secrets map[string]string `toml:"secrets,omitempty"`

	// The username that is used for making Redfish API requests.
	User string `toml:"user,omitempty"`

	// TunnelHost routes BMC requests through an SSH tunnel via this host. When empty,
	// requests go directly to the BMC and the ssh module is not used.
	TunnelHost string `toml:"tunnel_host,omitempty"`

	// ClusterID of the tunnel host in noderegistry for looking up cached Teleport node ID.
	TunnelHostClusterID string `toml:"tunnel_host_cluster_id,omitempty"`
}

func (mc ModuleConfig) Validate() error {
	return nil
}

type Module struct {
	config                   ModuleConfig
	ssh                      *ssh.Module
	credentials              CredentialProvider
	getConsoleTextFn         temporalutil.ExecuteActivityFunc[getConsoleTextActivityArgs, getConsoleTextActivityResult]
	getRedfishAvailabilityFn temporalutil.ExecuteActivityFunc[getRedfishAvailabilityActivityArgs, getRedfishAvailabilityActivityResult]
	confirmResetSuccessFn    temporalutil.ExecuteActivityFunc[confirmResetSuccessActivityArgs, confirmResetSuccessActivityResult]
	getLastResetTimestampFn  temporalutil.ExecuteActivityFunc[getLastResetTimestampActivityArgs, getLastResetTimestampActivityResult]
	requestFn                temporalutil.ExecuteActivityFunc[requestActivityArgs, requestActivityResult]
}

type requestActivityArgs struct {
	Target   string `json:"target"`
	Username string `json:"username"`
	BmcMAC   string `json:"bmc_mac"`
	Method   string `json:"method"`
	Path     string `json:"path"`
	Body     string `json:"body"`
}

type requestActivityResult struct {
	StatusCode int    `json:"status_code"`
	Body       string `json:"body"`
}

// RequestResult is the Starlark type representing a generic Redfish HTTP response.
type RequestResult struct {
	StatusCode int
	Body       string
}

func (r *RequestResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status_code": scriptrt.MakeStarValue("HTTP status code from the BMC.", r.StatusCode),
		"body":        scriptrt.MakeStarValue("Raw response body from the BMC.", r.Body),
	}
}

type getConsoleTextActivityArgs struct {
	Target     string `json:"target"`
	Username   string `json:"username"`
	BmcMAC     string `json:"bmc_mac"`
	BmcNetwork string `json:"bmc_network"`
}

type getConsoleTextActivityResult struct {
	Text string `json:"text"`
}

type getRedfishAvailabilityActivityArgs struct {
	Target     string `json:"target"`
	Username   string `json:"username"`
	BmcMAC     string `json:"bmc_mac"`
	BmcNetwork string `json:"bmc_network"`
}

type getRedfishAvailabilityActivityResult struct {
	Available bool `json:"available"`
}

type confirmResetSuccessActivityArgs struct {
	Target     string `json:"target"`
	Username   string `json:"username"`
	BmcMAC     string `json:"bmc_mac"`
	BmcNetwork string `json:"bmc_network"`
}

type confirmResetSuccessActivityResult struct {
	Success bool `json:"success"`
}

type getLastResetTimestampActivityArgs struct {
	Target     string `json:"target"`
	Username   string `json:"username"`
	BmcMAC     string `json:"bmc_mac"`
	BmcNetwork string `json:"bmc_network"`
}

type getLastResetTimestampActivityResult struct {
	LastResetTimestamp string `json:"last_reset_timestamp"`
}

// NewModule creates and returns a new redfish module.
// Pass a CredentialProvider to enable per-host BMC password lookup.
func NewModule(mc *ModuleConfig, w worker.Worker, ssh *ssh.Module, credentials CredentialProvider) (*Module, error) {
	if mc == nil {
		return nil, fmt.Errorf("redfish config: config cannot be nil")
	}

	if mc.TunnelHost != "" && ssh == nil {
		return nil, fmt.Errorf("redfish config: the ssh module is required when tunnel_host is set")
	}

	if err := mc.Validate(); err != nil {
		return nil, fmt.Errorf("redfish config validation failed: %w", err)
	}

	if credentials == nil {
		if mc.Secrets["REDFISH_PASSWORD"] == "" {
			return nil, fmt.Errorf("redfish config: REDFISH_PASSWORD is required when no credential provider is configured")
		}
		credentials = &staticCredentialProvider{password: mc.Secrets["REDFISH_PASSWORD"]}
	}

	m := &Module{
		config:      *mc,
		credentials: credentials,
	}
	if mc.TunnelHost != "" {
		m.ssh = ssh
	}

	// Register the getConsoleText activity
	timeout := temporalutil.Timeout{
		StartToClose:     5 * time.Minute,
		ScheduleToClose:  10 * time.Minute,
		HeartbeatTimeout: 30 * time.Second,
	}

	retry := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		InitialInterval: 10 * time.Second,
		MaximumAttempts: 2,
	})

	m.getConsoleTextFn = temporalutil.RegisterActivity(w, "redfish", "get_console_text",
		func(ctx context.Context, args getConsoleTextActivityArgs) (*getConsoleTextActivityResult, error) {
			text, err := getConsoleText(ctx, m, args.Target, args.Username, args.BmcMAC)
			if err != nil {
				return nil, err
			}
			return &getConsoleTextActivityResult{Text: *text}, nil
		}, timeout, retry)

	// Register the getRedfishAvailability activity
	m.getRedfishAvailabilityFn = temporalutil.RegisterActivity(w, "redfish", "get_redfish_availability",
		func(ctx context.Context, args getRedfishAvailabilityActivityArgs) (*getRedfishAvailabilityActivityResult, error) {
			available, err := getRedfishAvailability(ctx, m, args.Target, args.Username, args.BmcMAC)
			if err != nil {
				return nil, err
			}
			return &getRedfishAvailabilityActivityResult{Available: available}, nil
		}, timeout, retry)

	// Register the confirmResetSuccess activity
	m.confirmResetSuccessFn = temporalutil.RegisterActivity(w, "redfish", "confirm_reset_success",
		func(ctx context.Context, args confirmResetSuccessActivityArgs) (*confirmResetSuccessActivityResult, error) {
			success, err := confirmResetSuccess(ctx, m, args.Target, args.Username, args.BmcMAC)
			if err != nil {
				return nil, err
			}
			return &confirmResetSuccessActivityResult{Success: success}, nil
		}, timeout, retry)

	// Register the getLastResetTimestamp activity
	m.getLastResetTimestampFn = temporalutil.RegisterActivity(w, "redfish", "get_last_reset_timestamp",
		func(ctx context.Context, args getLastResetTimestampActivityArgs) (*getLastResetTimestampActivityResult, error) {
			lastResetTimestamp, err := getLastResetTimestamp(ctx, m, args.Target, args.Username, args.BmcMAC)
			if err != nil {
				return nil, err
			}
			return &getLastResetTimestampActivityResult{LastResetTimestamp: lastResetTimestamp}, nil
		}, timeout, retry)

	m.requestFn = temporalutil.RegisterActivity(w, "redfish", "request",
		func(ctx context.Context, args requestActivityArgs) (*requestActivityResult, error) {
			result, err := redfishRequest(ctx, m, args.Target, args.Username, args.BmcMAC, args.Method, args.Path, args.Body)
			if err != nil {
				return nil, err
			}
			return result, nil
		}, timeout, retry)

	return m, nil
}

// Doc implements the scriptrt.Module interface
func (m *Module) Doc() string {
	return "This module provides functionality for interacting with Redfish BMC interfaces to retrieve console text, check BMC availability, and perform BMC operations.\n\n" +
		"get_console_text requires the tesseract executable on the worker's PATH to extract text from BMC screen captures using OCR. " +
		"Worker images must install the tesseract-ocr package."
}

// Callers may pass either a bare BMC IP (empty bmcNetwork) or a hostname suffix pair
// for DNS-style targets; both forms must reach the same tunnel dial path.
func buildBMCTarget(nodeHostname, bmcNetwork string) string {
	if bmcNetwork == "" {
		return nodeHostname
	}
	return fmt.Sprintf("%s.%s", nodeHostname, bmcNetwork)
}

// ToStarDict implements the scriptrt.Module interface
func (m *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_console_text": scriptrt.MakeStarFn(
			"Retrieve console text from a host's BMC via Redfish API using Tesseract OCR. Requires the tesseract executable on the worker's PATH.",
			[]scriptrt.Param{
				{Name: "bmc_redfish_user", Doc: "The BMC Redfish username."},
				{Name: "bmc_network", Doc: "The BMC network domain."},
				{Name: "node_hostname", Doc: "The node identifier (e.g., 'example-dc-h100-004-011-033')."},
				{Name: "bmc_mac", Doc: "BMC MAC address used to look up per-host credentials. Leave empty to use the site-wide password from config.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "text", Doc: "The console text retrieved from the BMC."},
			},
			func(ctx workflow.Context, bmcRedfishUser string, bmcNetwork string, nodeHostname string, bmcMAC string) (string, error) {
				target := buildBMCTarget(nodeHostname, bmcNetwork)

				result, err := m.getConsoleTextFn(ctx, getConsoleTextActivityArgs{
					Target:     target,
					Username:   bmcRedfishUser,
					BmcMAC:     bmcMAC,
					BmcNetwork: bmcNetwork,
				}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.Text, nil
			},
		),
		"get_redfish_availability": scriptrt.MakeStarFn(
			"Check if the BMC Redfish API is available and responding.",
			[]scriptrt.Param{
				{Name: "bmc_redfish_user", Doc: "The BMC Redfish username."},
				{Name: "bmc_network", Doc: "The BMC network domain."},
				{Name: "node_hostname", Doc: "The node identifier (e.g., 'example-dc-h100-004-011-033')."},
				{Name: "bmc_mac", Doc: "BMC MAC address used to look up per-host credentials. Leave empty to use the site-wide password from config.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "available", Doc: "True for a responsive Redfish API. False for a direct probe when the BMC hostname is unknown, the endpoint is unreachable, or the probe times out. Authentication failures, invalid responses, and tunnel errors raise an error."},
			},
			func(ctx workflow.Context, bmcRedfishUser string, bmcNetwork string, nodeHostname string, bmcMAC string) (bool, error) {
				target := buildBMCTarget(nodeHostname, bmcNetwork)

				result, err := m.getRedfishAvailabilityFn(ctx, getRedfishAvailabilityActivityArgs{
					Target:     target,
					Username:   bmcRedfishUser,
					BmcMAC:     bmcMAC,
					BmcNetwork: bmcNetwork,
				}).Get(ctx)
				if err != nil {
					return false, err
				}
				return result.Available, nil
			},
		),
		"confirm_reset_success": scriptrt.MakeStarFn(
			"Confirm that the BMC reset was successful via the BMC's internal uptime.",
			[]scriptrt.Param{
				{Name: "bmc_redfish_user", Doc: "The BMC Redfish username."},
				{Name: "bmc_network", Doc: "The BMC network domain."},
				{Name: "node_hostname", Doc: "The node identifier (e.g., 'example-dc-h100-004-011-033')."},
				{Name: "bmc_mac", Doc: "BMC MAC address used to look up per-host credentials. Leave empty to use the site-wide password from config.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "success", Doc: "Boolean indicating if the BMC reset was successful."},
			},
			func(ctx workflow.Context, bmcRedfishUser string, bmcNetwork string, nodeHostname string, bmcMAC string) (bool, error) {
				target := buildBMCTarget(nodeHostname, bmcNetwork)

				result, err := m.confirmResetSuccessFn(ctx, confirmResetSuccessActivityArgs{
					Target:     target,
					Username:   bmcRedfishUser,
					BmcMAC:     bmcMAC,
					BmcNetwork: bmcNetwork,
				}).Get(ctx)
				if err != nil {
					return false, err
				}
				return result.Success, nil
			},
		),
		"get_bmc_last_reset_timestamp": scriptrt.MakeStarFn(
			"Retrieve the last reset timestamp from a host's BMC via Redfish API. Returns an RFC3339 timestamp string.",
			[]scriptrt.Param{
				{Name: "bmc_redfish_user", Doc: "The BMC Redfish username."},
				{Name: "bmc_network", Doc: "The BMC network domain."},
				{Name: "node_hostname", Doc: "The node identifier (e.g., 'example-dc-h100-004-011-033')."},
				{Name: "bmc_mac", Doc: "BMC MAC address used to look up per-host credentials. Leave empty to use the site-wide password from config.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "last_reset_timestamp", Doc: "The RFC3339 formatted last reset timestamp from the BMC Manager."},
			},
			func(ctx workflow.Context, bmcRedfishUser string, bmcNetwork string, nodeHostname string, bmcMAC string) (string, error) {
				target := buildBMCTarget(nodeHostname, bmcNetwork)

				result, err := m.getLastResetTimestampFn(ctx, getLastResetTimestampActivityArgs{
					Target:     target,
					Username:   bmcRedfishUser,
					BmcMAC:     bmcMAC,
					BmcNetwork: bmcNetwork,
				}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.LastResetTimestamp, nil
			},
		),
		"request": scriptrt.MakeStarFn(
			"Send a generic Redfish HTTP request to a BMC. Returns status_code and body.",
			[]scriptrt.Param{
				{Name: "bmc_redfish_user", Doc: "The BMC Redfish username."},
				{Name: "bmc_network", Doc: "The BMC network domain."},
				{Name: "node_hostname", Doc: "The node identifier or bare BMC IP (e.g., '7.243.150.104')."},
				{Name: "method", Doc: "HTTP method: GET, PATCH, POST, or PUT."},
				{Name: "path", Doc: "Redfish path starting with /redfish/v1 (e.g., '/redfish/v1/Systems')."},
				{Name: "body", Doc: "Optional JSON request body for PATCH, POST, and PUT.", Optional: true, Default: ""},
				{Name: "bmc_mac", Doc: "BMC MAC address used to look up per-host credentials. Leave empty to use the site-wide password from config.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "A RequestResult with status_code and body."},
			},
			func(ctx workflow.Context, bmcRedfishUser string, bmcNetwork string, nodeHostname string, method string, path string, body string, bmcMAC string) (*RequestResult, error) {
				target := buildBMCTarget(nodeHostname, bmcNetwork)

				result, err := m.requestFn(ctx, requestActivityArgs{
					Target:   target,
					Username: bmcRedfishUser,
					BmcMAC:   bmcMAC,
					Method:   method,
					Path:     path,
					Body:     body,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return &RequestResult{
					StatusCode: result.StatusCode,
					Body:       result.Body,
				}, nil
			},
		),
	}
}

// directEndpoint accepts a host or host:port while keeping HTTPS mandatory.
func directEndpoint(target string) (string, error) {
	if target == "" || strings.ContainsAny(target, "/?#@ \t\r\n") {
		return "", fmt.Errorf("Redfish target must be a host or host:port")
	}
	host, port := target, "443"
	if ip := net.ParseIP(strings.Trim(target, "[]")); ip != nil {
		host = ip.String()
	} else if strings.Contains(target, ":") {
		var err error
		host, port, err = net.SplitHostPort(target)
		if err != nil {
			return "", fmt.Errorf("invalid Redfish target: %w", err)
		}
	}
	n, err := strconv.Atoi(port)
	if host == "" || strings.ContainsAny(host, "[]") || err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("invalid Redfish target host or port")
	}
	// Resolvers can report empty DNS labels as a missing host. A single trailing dot is valid.
	if strings.HasPrefix(host, ".") || strings.Contains(host, "..") {
		return "", fmt.Errorf("invalid Redfish target: empty hostname label")
	}
	return "https://" + net.JoinHostPort(host, port), nil
}

// makeClient creates a new Redfish API client using the provided target host, credentials, and an optional listener.
func makeClient(target, username, password string, listener net.Listener) (*gofish.APIClient, error) {
	return makeClientWithContext(context.Background(), target, username, password, listener)
}

func makeClientWithContext(ctx context.Context, target, username, password string, listener net.Listener) (*gofish.APIClient, error) {
	var httpClient *http.Client
	var redfishEndpoint string

	if listener != nil {
		// Extract the port from the listener
		listenerPort := listener.Addr().(*net.TCPAddr).Port

		// Use a custom transport that creates direct connections through the tunnel
		transport := &http.Transport{
			Dial: func(network, addr string) (net.Conn, error) {
				// Connect directly to the tunnel listener (which forwards to the target)
				conn, err := net.Dial("tcp", fmt.Sprintf("localhost:%d", listenerPort))
				if err != nil {
					return nil, fmt.Errorf("failed to dial tunnel: %w", err)
				}
				return conn, nil
			},
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
			TLSHandshakeTimeout: 10 * time.Second,
		}
		httpClient = &http.Client{
			Transport: transport,
			Timeout:   30 * time.Second,
		}
		// When using tunnel, we connect to localhost since the tunnel handles the routing
		redfishEndpoint = fmt.Sprintf("https://localhost:%d", listenerPort)
	} else {
		// Use the local tunnel endpoint for connection
		httpClient = &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				TLSHandshakeTimeout: 10 * time.Second,
			},
			Timeout: 30 * time.Second,
		}
		// Update the endpoint to use the target host and port
		endpoint, err := directEndpoint(target)
		if err != nil {
			return nil, err
		}
		redfishEndpoint = endpoint
	}

	client_config := gofish.ClientConfig{
		Endpoint:   redfishEndpoint,
		Username:   username,
		Password:   password,
		HTTPClient: httpClient,
	}

	client, err := gofish.ConnectContext(ctx, client_config)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redfish API: %w", err)
	}

	return client, nil
}

// oemDumpServiceRequest represents the request body for the OEM DumpService actions in the redfish API.
type oemDumpServiceRequest struct {
	DumpType   string `json:"DumpType"`
	ActionType string `json:"ActionType"`
}

func validateRedfishRequestPath(path string) error {
	if path == "" {
		return fmt.Errorf("path is required")
	}
	if !strings.HasPrefix(path, "/redfish/v1") {
		return fmt.Errorf("path must start with /redfish/v1")
	}
	return nil
}

func validateRedfishRequestMethod(method string) (string, error) {
	normalized := strings.ToUpper(strings.TrimSpace(method))
	switch normalized {
	case http.MethodGet, http.MethodPatch, http.MethodPost, http.MethodPut:
		return normalized, nil
	default:
		return "", fmt.Errorf("unsupported HTTP method %q (allowed: GET, PATCH, POST, PUT)", method)
	}
}

func validateRedfishRequestBody(method, body string) error {
	if method == http.MethodGet && body != "" {
		return fmt.Errorf("request body is not allowed for GET")
	}
	if body == "" {
		return nil
	}
	if !json.Valid([]byte(body)) {
		return fmt.Errorf("request body is not valid JSON")
	}
	return nil
}

func redfishRequest(ctx context.Context, redfishModule *Module, target, username, bmcMAC, method, path, body string) (*requestActivityResult, error) {
	if redfishModule == nil {
		return nil, fmt.Errorf("redfish module cannot be nil")
	}

	method, err := validateRedfishRequestMethod(method)
	if err != nil {
		return nil, err
	}
	if pathErr := validateRedfishRequestPath(path); pathErr != nil {
		return nil, pathErr
	}
	if bodyErr := validateRedfishRequestBody(method, body); bodyErr != nil {
		return nil, bodyErr
	}

	password, err := redfishModule.credentials.GetPassword(ctx, bmcMAC)
	if err != nil {
		return nil, fmt.Errorf("failed to get BMC password: %w", err)
	}

	var client *gofish.APIClient
	var tunnel *ssh.Tunnel

	if redfishModule.ssh != nil {
		tunnel, err = redfishModule.ssh.CreateTunnel(ctx, ssh.TunnelArgs{
			TunnelHost:          redfishModule.config.TunnelHost,
			Target:              target,
			TunnelHostClusterID: redfishModule.config.TunnelHostClusterID,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create tunnel: %w", err)
		}
	}

	var listener net.Listener
	clientTarget := target
	if tunnel != nil {
		listener = tunnel.Listener
		clientTarget = "localhost"
	}

	client, err = makeClient(clientTarget, username, password, listener)
	if err != nil {
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return nil, fmt.Errorf("failed to create Redfish client: %w", err)
	}
	defer client.Logout()
	if tunnel != nil && tunnel.Cancel != nil {
		defer tunnel.Cancel()
	}

	var payload any
	if body != "" {
		payload = json.RawMessage(body)
	}

	var resp *http.Response
	switch method {
	case http.MethodGet:
		resp, err = client.Get(path)
	case http.MethodPatch:
		resp, err = client.Patch(path, payload)
	case http.MethodPost:
		resp, err = client.Post(path, payload)
	case http.MethodPut:
		resp, err = client.Put(path, payload)
	}
	if err != nil {
		return nil, fmt.Errorf("redfish %s %s failed: %w", method, path, err)
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read redfish response body: %w", err)
	}

	return &requestActivityResult{
		StatusCode: resp.StatusCode,
		Body:       string(responseBody),
	}, nil
}

func bmcUnreachable(err error) bool {
	var dnsErr *net.DNSError
	var netErr net.Error
	return (errors.As(err, &dnsErr) && dnsErr.IsNotFound) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) ||
		(errors.As(err, &netErr) && netErr.Timeout())
}

func probeLoginError(loginErr, cancelCause error) error {
	// A deadline can race with a completed response. Only translate a canceled login.
	if errors.Is(loginErr, context.Canceled) && errors.Is(cancelCause, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return loginErr
}

func probeDirectRedfish(ctx context.Context, target, username, password string) (*gofish.Service, error) {
	probeCtx, cancelProbe := context.WithTimeout(ctx, 20*time.Second)
	defer cancelProbe()

	// gofish reuses its connection context for Logout. Forward cancellation only
	// during login so even a late session gets a separate, bounded cleanup window.
	clientCtx, cancelClient := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelClient(nil)
	stop := context.AfterFunc(probeCtx, func() { cancelClient(probeCtx.Err()) })
	client, err := makeClientWithContext(clientCtx, target, username, password, nil)
	stop()
	if err != nil {
		return nil, probeLoginError(err, context.Cause(clientCtx))
	}

	client.HTTPClient.Timeout = 5 * time.Second
	client.Logout()
	return client.Service, ctx.Err()
}

// getRedfishAvailability checks if the Redfish API is available and responding.
func getRedfishAvailability(ctx context.Context, redfishModule *Module, target, username, bmcMAC string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if redfishModule == nil {
		return false, fmt.Errorf("redfish module cannot be nil")
	}

	password, err := redfishModule.credentials.GetPassword(ctx, bmcMAC)
	if err != nil {
		return false, fmt.Errorf("failed to get BMC password: %w", err)
	}

	var client *gofish.APIClient
	var tunnel *ssh.Tunnel

	if redfishModule.ssh != nil {
		// Create tunnel through jumpbox
		tunnel, err = redfishModule.ssh.CreateTunnel(ctx, ssh.TunnelArgs{
			TunnelHost:          redfishModule.config.TunnelHost,
			Target:              target,
			TunnelHostClusterID: redfishModule.config.TunnelHostClusterID,
		})
		if err != nil {
			return false, fmt.Errorf("failed to create tunnel: %w", err)
		}
	}

	var service *gofish.Service
	if tunnel != nil {
		client, err = makeClient("localhost", username, password, tunnel.Listener)
		if err == nil {
			defer client.Logout()
			service = client.Service
		}
	} else {
		service, err = probeDirectRedfish(ctx, target, username, password)
	}
	if err != nil {
		// Clean up tunnel if client creation fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if tunnel == nil && bmcUnreachable(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to create Redfish client: %w", err)
	}

	// Try to get the service root to confirm the API is responding
	if service == nil {
		// Clean up tunnel if service check fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return false, fmt.Errorf("redfish service is not available")
	}

	// Check if we can access basic service information
	if service.ID == "" {
		// Clean up tunnel if service ID check fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return false, fmt.Errorf("redfish service ID is empty")
	}

	// Clean up tunnel on successful completion
	if tunnel != nil && tunnel.Cancel != nil {
		tunnel.Cancel()
	}

	return true, nil
}

// getLastResetTimestamp retrieves the LastResetTime timestamp string from the BMC Manager via Redfish.
func getLastResetTimestamp(ctx context.Context, redfishModule *Module, target, username, bmcMAC string) (string, error) {
	if redfishModule == nil {
		return "", fmt.Errorf("redfish module cannot be nil")
	}

	password, err := redfishModule.credentials.GetPassword(ctx, bmcMAC)
	if err != nil {
		return "", fmt.Errorf("failed to get BMC password: %w", err)
	}

	var client *gofish.APIClient
	var tunnel *ssh.Tunnel

	if redfishModule.ssh != nil {
		// Create tunnel through jumpbox
		tunnel, err = redfishModule.ssh.CreateTunnel(ctx, ssh.TunnelArgs{
			TunnelHost:          redfishModule.config.TunnelHost,
			Target:              target,
			TunnelHostClusterID: redfishModule.config.TunnelHostClusterID,
		})
		if err != nil {
			return "", fmt.Errorf("failed to create tunnel: %w", err)
		}
	}

	// Connect to BMC through the tunnel or directly
	var listener net.Listener
	var clientTarget string
	if tunnel != nil {
		listener = tunnel.Listener
		clientTarget = "localhost"
	} else {
		listener = nil
		clientTarget = target
	}
	client, err = makeClient(clientTarget, username, password, listener)
	if err != nil {
		// Clean up tunnel if client creation fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return "", fmt.Errorf("failed to create Redfish client: %w", err)
	}
	defer client.Logout()

	// Get the service root
	service := client.Service
	if service == nil {
		// Clean up tunnel if service check fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return "", fmt.Errorf("redfish service is not available")
	}

	// Get the managers collection
	managers, err := service.Managers()
	if err != nil {
		// Clean up tunnel if managers access fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return "", fmt.Errorf("failed to get managers: %w", err)
	}

	if len(managers) == 0 {
		// Clean up tunnel if no managers found
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return "", fmt.Errorf("no managers found")
	}

	targetManager := selectManagerForLastReset(managers)
	if targetManager == nil {
		// Clean up tunnel if target manager not found
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return "", fmt.Errorf("no suitable manager found for last reset timestamp")
	}

	lastResetTimestamp := targetManager.LastResetTime

	// Clean up tunnel on successful completion
	if tunnel != nil && tunnel.Cancel != nil {
		tunnel.Cancel()
	}

	if lastResetTimestamp == "" {
		return "", fmt.Errorf("no last reset timestamp available")
	}

	return lastResetTimestamp, nil
}

// BMC vendors disagree on manager naming, so a single Name match is not portable
// across Supermicro (supported deployments) and OpenBMC GB200 fleets.
func selectManagerForLastReset(managers []*redfish.Manager) *redfish.Manager {
	for _, manager := range managers {
		if manager.Name == "Manager" {
			return manager
		}
	}
	for _, manager := range managers {
		if manager.ID == "BMC_0" {
			return manager
		}
	}
	for _, manager := range managers {
		if manager.LastResetTime != "" {
			return manager
		}
	}
	return nil
}

// confirmResetSuccess checks the BMC's internal uptime to determine if the last reset was successful.
func confirmResetSuccess(ctx context.Context, redfishModule *Module, target, username, bmcMAC string) (bool, error) {
	lastResetTimestamp, err := getLastResetTimestamp(ctx, redfishModule, target, username, bmcMAC)
	if err != nil {
		return false, err
	}

	// Parse the timestamp in RFC3339 format (e.g., "2025-09-17T18:23:27Z")
	resetTime, err := time.Parse(time.RFC3339, lastResetTimestamp)
	if err != nil {
		return false, fmt.Errorf("failed to parse last reset timestamp '%s': %w", lastResetTimestamp, err)
	}

	// Check if the reset time is within the last 15 minutes
	now := time.Now()
	timeDiff := now.Sub(resetTime)
	isWithin15Minutes := timeDiff <= 15*time.Minute

	return isWithin15Minutes, nil
}

// getConsoleText retrieves a screenshot of the console text via Redfish, then OCRs the image to extract text.
// TODO: we could split this function up into two, one to get the screenshot and one to OCR the image. If there's value
// in keeping the raw image, this is probably the besy wat to go about it. Grab image in one function,
// upload to s3 in another, run ocr in a third.
func getConsoleText(ctx context.Context, redfishModule *Module, target, username, bmcMAC string) (*string, error) {
	if redfishModule == nil {
		return nil, fmt.Errorf("redfish module cannot be nil")
	}

	password, err := redfishModule.credentials.GetPassword(ctx, bmcMAC)
	if err != nil {
		return nil, fmt.Errorf("failed to get BMC password: %w", err)
	}

	var client *gofish.APIClient
	var tunnel *ssh.Tunnel

	if redfishModule.ssh != nil {
		// Create tunnel through jumpbox
		tunnel, err = redfishModule.ssh.CreateTunnel(ctx, ssh.TunnelArgs{
			TunnelHost:          redfishModule.config.TunnelHost,
			Target:              target,
			TunnelHostClusterID: redfishModule.config.TunnelHostClusterID,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create tunnel: %w", err)
		}
	}

	// Connect to BMC through the tunnel or directly
	var listener net.Listener
	var clientTarget string
	if tunnel != nil {
		listener = tunnel.Listener
		clientTarget = "localhost"
	} else {
		listener = nil
		clientTarget = target
	}
	client, err = makeClient(clientTarget, username, password, listener)
	if err != nil {
		// Clean up tunnel if client creation fails
		if tunnel != nil && tunnel.Cancel != nil {
			tunnel.Cancel()
		}
		return nil, fmt.Errorf("failed to create Redfish client: %w", err)
	}
	defer client.Logout()

	// URL for the OEM DumpService.  Same used for both creating and downloading
	dumpServiceUrl := "/redfish/v1/Oem/Supermicro/DumpService/Actions/OemDumpService.Collect"

	// Request body to create a screen capture
	createScreenCaptureRequest := oemDumpServiceRequest{
		DumpType:   "ScreenCapture",
		ActionType: "Create",
	}

	// Request body to download the screen capture
	downloadScreenCaptureRequest := oemDumpServiceRequest{
		DumpType:   "ScreenCapture",
		ActionType: "Download",
	}

	// Trigger the BMC to create a new screen capture
	resp, err := client.Post(
		dumpServiceUrl,
		createScreenCaptureRequest,
	)
	if err != nil {
		return nil, fmt.Errorf("error creating screen capture: %w", err)
	}

	// There is no response body to read, but we need to close it anyway.
	defer resp.Body.Close()

	// No body to read, but read it anyway to ensure the request is complete.
	_, err = io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("error reading response body: %w", err)
	}

	// Check if the response status code is 200 OK
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to create screen capture, status code: %d", resp.StatusCode)
	}

	// Trigger the BMC to download the screen capture
	resp2, err := client.Post(
		dumpServiceUrl,
		downloadScreenCaptureRequest,
	)
	if err != nil {
		return nil, fmt.Errorf("error downloading screen capture: %w", err)
	}

	// Schedule the response body to be closed
	defer resp2.Body.Close()

	// Check if the response status code is 200 OK
	if resp2.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to download screen capture, status code: %d", resp2.StatusCode)
	}

	// Create a temporary file to save the image
	tmpImgFile, err := os.CreateTemp("", "bmc-screencap-*.jpg")
	if err != nil {
		return nil, fmt.Errorf("failed to create temporary image file: %w", err)
	}

	// Schedule the temporary image file to be closed and deleted
	defer tmpImgFile.Close()

	// Copy the response body to the temporary image file
	_, err = io.Copy(tmpImgFile, resp2.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to copy image from request body to temporary file: %w", err)
	}

	// Explicitly close the temporary image file.  This should make sure the
	// content is written to the file before we do anything else with it.
	// Check the close for failures, because we are going to immediately run
	// tesseract on it.
	err = tmpImgFile.Close()
	if err != nil {
		return nil, fmt.Errorf("failed to close temporary image file: %w", err)
	}

	// Make sure we have a tesseract binary in the PATH.  This is required to run
	// the OCR command.  If it is not found, return an error.
	tesseractPath, err := exec.LookPath("tesseract")
	if err != nil {
		return nil, fmt.Errorf("tesseract binary not found in PATH: %w", err)
	}

	// Run tesseract command to perform OCR on the image.  It adds .txt to the
	// end of the outputbase name.  Just pass in the same name for both,
	// and it will create a .txt file with the OCR result.
	cmd := exec.Command(
		tesseractPath,
		tmpImgFile.Name(),
		tmpImgFile.Name(),
		"-l", "eng",
		"--psm", "6",
		"--dpi", "150",
		"-c", "tessedit_char_whitelist=abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.,;:()[]{}!@#$%^&*-_=+<>/?\\|\"' ",
	)

	// Capture stderr in case of errors
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	// Run tesseract command
	if err = cmd.Run(); err != nil {
		return nil, fmt.Errorf("tesseract execution failed: %w, stderr: %s", err, stderr.String())
	}

	// This is the name of the text file that tesseract creates.  We pass in
	// the same name for both input and output, so it will create a .txt file
	// with the same name as the input image file.
	tmpTextFileName := tmpImgFile.Name() + ".txt"

	// Schedule the temporary text file to be deleted
	defer os.Remove(tmpTextFileName) // Clean up text file

	// Read the OCR result from the output file
	resultBytes, err := os.ReadFile(tmpTextFileName)
	if err != nil {
		return nil, fmt.Errorf("failed to read OCR output file: %w", err)
	}

	// Convert bytes to string and trim whitespace
	text := strings.TrimSpace(string(resultBytes))

	// Clean up tunnel if it was created
	if tunnel != nil && tunnel.Cancel != nil {
		tunnel.Cancel()
	}

	return &text, nil
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("Generic Redfish HTTP response (status_code and body).", &RequestResult{}),
	}
}
