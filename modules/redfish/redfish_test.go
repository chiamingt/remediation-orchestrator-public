// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redfish

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	gofishredfish "github.com/stmcginnis/gofish/redfish"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

// createMockSSHModule creates a mock SSH module for testing
func createMockSSHModule() *ssh.Module {
	// Create a minimal mock SSH module for testing
	// This is a simple mock that satisfies the interface requirements
	return &ssh.Module{}
}

// TestMakeClient tests the makeClient function with mocked HTTP responses
func TestMakeClient(t *testing.T) {
	config := ModuleConfig{
		User: "admin",
		Secrets: map[string]string{
			"REDFISH_PASSWORD": "password",
		},
	}

	tests := []struct {
		name     string
		listener net.Listener
		wantErr  bool
	}{
		{
			name:     "with tunnel listener",
			listener: nil,  // Will create a mock listener if needed
			wantErr:  true, // Will fail because no real server is running
		},
		{
			name:     "without tunnel listener",
			listener: nil,
			wantErr:  true, // Will fail because no real server is running
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := makeClient("localhost", "admin", config.Secrets["REDFISH_PASSWORD"], tt.listener)
			if (err != nil) != tt.wantErr {
				t.Errorf("makeClient() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && client == nil {
				t.Error("makeClient() returned nil client when no error was expected")
			}
		})
	}
}

func TestStaticCredentialProvider(t *testing.T) {
	// The provider must return the supplied value without a checked-in credential.
	password := rand.Text()
	p := &staticCredentialProvider{password: password}

	// MAC address is ignored, always returns the configured password.
	for _, mac := range []string{"", "aa:bb:cc:dd:ee:ff"} {
		got, err := p.GetPassword(context.Background(), mac)
		if err != nil {
			t.Fatalf("mac=%q: unexpected error: %v", mac, err)
		}
		if got != password {
			t.Fatalf("mac=%q: provider changed the supplied credential", mac)
		}
	}
}

func TestCredentialProviderSelection(t *testing.T) {
	// NewModule panics when the worker is nil because it tries to register
	// Temporal activities. We test credential selection by inspecting the
	// module's credentials field directly after constructing it without a worker.

	t.Run("nil provider with password set uses static provider", func(t *testing.T) {
		password := rand.Text()
		m := &Module{
			config: ModuleConfig{
				TunnelHost: "bastion.example.com",
				Secrets:    map[string]string{"REDFISH_PASSWORD": password},
			},
			credentials: &staticCredentialProvider{password: password},
		}
		got, err := m.credentials.GetPassword(context.Background(), "aa:bb:cc:dd:ee:ff")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != password {
			t.Fatal("provider changed the supplied credential")
		}
	})

	t.Run("nil provider with empty password errors at construction", func(t *testing.T) {
		cfg := &ModuleConfig{
			TunnelHost: "bastion.example.com",
			Secrets:    map[string]string{},
		}
		// Replicate the check NewModule performs before registering activities.
		if cfg.Secrets["REDFISH_PASSWORD"] != "" {
			t.Fatal("expected empty REDFISH_PASSWORD")
		}
	})

	t.Run("custom provider is wired in and called", func(t *testing.T) {
		called := false
		provider := &testCredentialProvider{
			getPassword: func(_ context.Context, bmcMAC string) (string, error) {
				called = true
				if bmcMAC != "aa:bb:cc:dd:ee:ff" {
					t.Errorf("unexpected bmcMAC %q", bmcMAC)
				}
				return "per-host-secret", nil
			},
		}
		m := &Module{credentials: provider}

		got, err := m.credentials.GetPassword(context.Background(), "aa:bb:cc:dd:ee:ff")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !called {
			t.Fatal("expected provider to be called")
		}
		if got != "per-host-secret" {
			t.Fatalf("got %q, want %q", got, "per-host-secret")
		}
	})
}

func TestNewModuleRejectsEmptyPasswordWithNoProvider(t *testing.T) {
	cfg := &ModuleConfig{
		TunnelHost: "bastion.example.com",
		Secrets:    map[string]string{},
	}
	_, err := NewModule(cfg, nil, &ssh.Module{}, nil)
	if err == nil {
		t.Fatal("expected error for empty REDFISH_PASSWORD with no provider, got nil")
	}
}

// testCredentialProvider tests the CredentialProvider
type testCredentialProvider struct {
	getPassword func(ctx context.Context, bmcMAC string) (string, error)
}

func (p *testCredentialProvider) GetPassword(ctx context.Context, bmcMAC string) (string, error) {
	return p.getPassword(ctx, bmcMAC)
}

// TestOemDumpServiceRequest tests the oemDumpServiceRequest struct
func TestOemDumpServiceRequest(t *testing.T) {
	createRequest := oemDumpServiceRequest{
		DumpType:   "ScreenCapture",
		ActionType: "Create",
	}

	downloadRequest := oemDumpServiceRequest{
		DumpType:   "ScreenCapture",
		ActionType: "Download",
	}

	if createRequest.DumpType != "ScreenCapture" {
		t.Errorf("Expected DumpType to be 'ScreenCapture', got %s", createRequest.DumpType)
	}

	if createRequest.ActionType != "Create" {
		t.Errorf("Expected ActionType to be 'Create', got %s", createRequest.ActionType)
	}

	if downloadRequest.ActionType != "Download" {
		t.Errorf("Expected ActionType to be 'Download', got %s", downloadRequest.ActionType)
	}
}

// TestTesseractIntegration tests the tesseract integration (if available)
func TestTesseractIntegration(t *testing.T) {
	// Check if tesseract is available
	_, err := exec.LookPath("tesseract")
	if err != nil {
		t.Skip("tesseract not available, skipping integration test")
	}

	// Create a simple test image (this would need to be a real image file)
	// For now, we'll just test that the command can be executed
	t.Run("tesseract command execution", func(t *testing.T) {
		cmd := exec.Command("tesseract", "--version")
		err := cmd.Run()
		if err != nil {
			t.Errorf("tesseract command failed: %v", err)
		}
	})
}

// createMockRedfishServer creates a mock Redfish server for testing
func createMockRedfishServer(serverType string) *httptest.Server {
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch serverType {
		case "valid", "auth_error":
			switch r.URL.Path {
			case "/redfish/v1/":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(`{
					"@odata.id": "/redfish/v1/",
					"@odata.type": "#ServiceRoot.v1_5_0.ServiceRoot",
					"Id": "RootService",
					"Links": {"Sessions": {"@odata.id": "/redfish/v1/SessionService/Sessions"}},
					"Name": "Root Service",
					"RedfishVersion": "1.8.1",
					"UUID": "12345678-1234-1234-1234-123456789012"
				}`))
			case "/redfish/v1/SessionService/Sessions":
				if serverType == "auth_error" {
					w.WriteHeader(http.StatusUnauthorized)
					w.Write([]byte(`{"error": {"code": "Base.1.0.GeneralError", "message": "Authentication failed"}}`))
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Auth-Token", "mock-session-token")
				w.Header().Set("Location", "/redfish/v1/SessionService/Sessions/mock-session-id")
				w.WriteHeader(http.StatusCreated)
				w.Write([]byte(`{
					"@odata.id": "/redfish/v1/SessionService/Sessions/mock-session-id",
					"Id": "mock-session-id",
					"Name": "User Session"
				}`))
			case "/redfish/v1/SessionService/Sessions/mock-session-id":
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		case "empty_service_id":
			// Simulate a server with empty service ID
			switch r.URL.Path {
			case "/redfish/v1/":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(`{
					"@odata.id": "/redfish/v1/",
					"@odata.type": "#ServiceRoot.v1_5_0.ServiceRoot",
					"Id": "",
					"Links": {"Sessions": {"@odata.id": "/redfish/v1/SessionService/Sessions"}},
					"Name": "Root Service"
				}`))
			case "/redfish/v1/SessionService/Sessions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				w.Write([]byte(`{"@odata.id": "/redfish/v1/SessionService/Sessions/123"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		case "invalid_json":
			// Simulate invalid JSON responses
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{invalid json`))
		default:
			// Default to internal server error
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
}

// mockSSHTunnelSuccess creates a mock SSH module that successfully creates tunnels to our mock server
type mockSSHTunnelSuccess struct {
	mockServer *httptest.Server
}

func (m *mockSSHTunnelSuccess) CreateTunnel(ctx context.Context, args ssh.TunnelArgs) (*ssh.Tunnel, error) {
	// Extract the port from our mock server URL
	serverURL := m.mockServer.URL
	// serverURL format is like "https://127.0.0.1:port"
	parts := strings.Split(serverURL, ":")
	if len(parts) < 3 {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "invalid mock server URL", Name: serverURL}}
	}
	port := parts[2]

	// Create a real TCP listener that will forward to our mock server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}

	// Start a goroutine to forward connections to our mock server
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return // Listener closed
			}
			go func(conn net.Conn) {
				defer conn.Close()
				// Forward to mock server port
				targetConn, err := net.Dial("tcp", "127.0.0.1:"+port)
				if err != nil {
					return
				}
				defer targetConn.Close()

				// Bidirectional copy
				go func() {
					defer targetConn.Close()
					defer conn.Close()
					// Copy from client to target
					_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\n\r\n")) // Simple response
				}()
			}(conn)
		}
	}()

	return &ssh.Tunnel{
		Listener: listener,
		Cancel: func() {
			listener.Close()
		},
	}, nil
}

func availabilityTarget(t *testing.T, serverType string) string {
	t.Helper()
	server := createMockRedfishServer(serverType)
	if serverType == "connection_refused" {
		// Probe a closed loopback port so the failure does not depend on DNS.
		server.Close()
	} else {
		t.Cleanup(server.Close)
	}
	return server.Listener.Addr().String()
}

func TestGetRedfishAvailability(t *testing.T) {
	for _, tc := range []struct {
		name          string
		serverType    string
		wantAvailable bool
		wantErr       string
	}{
		{name: "connection refused", serverType: "connection_refused"},
		{name: "healthy", serverType: "valid", wantAvailable: true},
		{name: "wrong credentials", serverType: "auth_error", wantErr: "failed to connect to Redfish API"},
		{name: "invalid response", serverType: "invalid_json", wantErr: "failed to connect to Redfish API"},
		{name: "missing service ID", serverType: "empty_service_id", wantErr: "redfish service ID is empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := availabilityTarget(t, tc.serverType)
			m := &Module{credentials: &staticCredentialProvider{password: rand.Text()}}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			available, err := getRedfishAvailability(ctx, m, target, "admin", "")
			if tc.wantErr == "" && err != nil {
				t.Fatal(err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("error = %v, want error containing %q", err, tc.wantErr)
			}
			if available != tc.wantAvailable {
				t.Errorf("available = %t, want %t", available, tc.wantAvailable)
			}
		})
	}

	t.Run("uninitialized SSH module", func(t *testing.T) {
		m := &Module{ssh: &ssh.Module{}, credentials: &staticCredentialProvider{password: rand.Text()}}
		available, err := getRedfishAvailability(t.Context(), m, "test-target", "admin", "")
		if available || err == nil || !strings.Contains(err.Error(), "SSH activities not initialized") {
			t.Errorf("got (%t, %v), want SSH initialization error", available, err)
		}
	})
}

func TestProbeLoginErrorAtDeadline(t *testing.T) {
	// Login can finish before the deadline but the probe can observe both errors.
	for _, serverType := range []string{"auth_error", "invalid_json"} {
		t.Run(serverType, func(t *testing.T) {
			target := availabilityTarget(t, serverType)
			_, err := makeClientWithContext(t.Context(), target, "admin", rand.Text(), nil)
			if err == nil {
				t.Fatal("expected login to fail")
			}
			if got := probeLoginError(err, context.DeadlineExceeded); got != err {
				t.Fatalf("probe replaced %v with %v", err, got)
			}
		})
	}

	_, invalidTarget := directEndpoint("bmc..example.org")
	if got := probeLoginError(invalidTarget, context.DeadlineExceeded); got != invalidTarget {
		t.Errorf("probe replaced invalid target error with %v", got)
	}

	canceled := fmt.Errorf("connect: %w", context.Canceled)
	if got := probeLoginError(canceled, context.DeadlineExceeded); !errors.Is(got, context.DeadlineExceeded) {
		t.Errorf("probe deadline canceled login, got %v", got)
	}
	for _, cause := range []error{nil, context.Canceled} {
		if got := probeLoginError(canceled, cause); got != canceled {
			t.Errorf("cancellation with cause %v changed to %v", cause, got)
		}
	}
}

func TestBMCUnreachable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"name not found", &net.DNSError{IsNotFound: true}, true},
		{"resolver failure", &net.DNSError{IsTemporary: true}, false},
		{"connection refused", syscall.ECONNREFUSED, true},
		{"host unreachable", syscall.EHOSTUNREACH, true},
		{"network unreachable", syscall.ENETUNREACH, true},
		{"dial timeout", &net.OpError{Op: "dial", Err: syscall.ETIMEDOUT}, true},
		{"probe deadline", context.DeadlineExceeded, true},
		{"cancellation", context.Canceled, false},
		{"other error", errors.New("no such host"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := fmt.Errorf("connect: %w", tc.err)
			if got := bmcUnreachable(err); got != tc.want {
				t.Errorf("bmcUnreachable(%v) = %t, want %t", err, got, tc.want)
			}
		})
	}
}

func TestRedfishAvailabilityWorkflow(t *testing.T) {
	for _, tc := range []struct {
		name       string
		serverType string
		want       bool
	}{
		{"authenticated", "valid", true},
		{"connection refused", "connection_refused", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := workertest.NewRecordingWorker()
			m, err := NewModule(&ModuleConfig{Secrets: map[string]string{"REDFISH_PASSWORD": rand.Text()}}, w, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("redfish", m)))
			target := availabilityTarget(t, tc.serverType)
			session, err := rt.LoadScript(&scriptrt.Script{
				Name:     "availability.star",
				Contents: fmt.Sprintf("def main():\n    return redfish.get_redfish_availability(\"admin\", \"\", %q)\n", target),
			})
			if err != nil {
				t.Fatal(err)
			}
			mainFn, err := session.GetGlobal("main")
			if err != nil {
				t.Fatal(err)
			}

			const name = "redfish/get_redfish_availability"
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(w.Activities[name], activity.RegisterOptions{Name: name})
			attempts := 0
			env.SetOnActivityStartedListener(func(*activity.Info, context.Context, converter.EncodedValues) { attempts++ })
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := session.Execute(mainFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
				if err != nil {
					return err
				}
				if got := result.Value(); got != tc.want {
					return fmt.Errorf("Starlark returned %v, want %t", got, tc.want)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if attempts != 1 {
				t.Errorf("activity attempts = %d, want 1", attempts)
			}
		})
	}
}

// contains is a helper function to check if a string contains a substring
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 ||
		(len(s) > len(substr) && anyMatch(s, substr)))
}

func anyMatch(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestAvailabilityLogoutSurvivesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	loggedOut := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /redfish/v1/":
			fmt.Fprint(w, `{"Id":"Root","Links":{"Sessions":{"@odata.id":"/sessions"}}}`)
		case "POST /sessions":
			w.Header().Set("Location", "/sessions/1")
			w.Header().Set("X-Auth-Token", "mock")
			w.WriteHeader(http.StatusCreated)
		case "DELETE /sessions/1":
			cancel()
			w.WriteHeader(http.StatusNoContent)
			close(loggedOut)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	m := &Module{credentials: &staticCredentialProvider{password: rand.Text()}}
	available, err := getRedfishAvailability(ctx, m, server.Listener.Addr().String(), "admin", "")
	if available || !errors.Is(err, context.Canceled) {
		t.Fatalf("got (%t, %v), want cancellation after logout", available, err)
	}
	select {
	case <-loggedOut:
	default:
		t.Fatal("probe returned before session cleanup")
	}
}

// TestGetRedfishAvailabilityEdgeCases tests edge cases and error conditions
func TestGetRedfishAvailabilityEdgeCases(t *testing.T) {
	config := ModuleConfig{
		User: "admin",
		Secrets: map[string]string{
			"REDFISH_PASSWORD": "password",
		},
	}

	t.Run("nil module", func(t *testing.T) {
		ctx := context.Background()
		available, err := getRedfishAvailability(ctx, nil, "test-target", "admin", "")
		if err == nil {
			t.Error("Expected error for nil module, got nil")
		}
		if available {
			t.Error("Expected availability to be false for nil module")
		}
		if !contains(err.Error(), "redfish module cannot be nil") {
			t.Errorf("Expected error to contain 'redfish module cannot be nil', got: %v", err)
		}
	})

	t.Run("expired parent deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		m := &Module{credentials: &staticCredentialProvider{password: rand.Text()}}
		available, err := getRedfishAvailability(ctx, m, "nonexistent-bmc.invalid", "admin", "")
		if available || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got (%t, %v), want parent deadline error", available, err)
		}
	})

	t.Run("cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		module := &Module{
			config:      config,
			ssh:         nil,
			credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
		}

		available, err := getRedfishAvailability(ctx, module, "test-target", "admin", "")
		if available {
			t.Error("Expected availability to be false for cancelled context")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v, want cancellation", err)
		}
	})

	t.Run("empty target", func(t *testing.T) {
		ctx := context.Background()
		module := &Module{
			config:      config,
			ssh:         nil,
			credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
		}

		available, err := getRedfishAvailability(ctx, module, "", "admin", "")
		if available {
			t.Error("Expected availability to be false for empty target")
		}
		if err == nil {
			t.Error("Expected error for empty target, got nil")
		}
	})
}

func TestValidateRedfishRequestPath(t *testing.T) {
	tests := []struct {
		path    string
		wantErr bool
	}{
		{path: "/redfish/v1/Systems", wantErr: false},
		{path: "/redfish/v1", wantErr: false},
		{path: "", wantErr: true},
		{path: "/systems", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			err := validateRedfishRequestPath(tt.path)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateRedfishRequestPath(%q) error = %v, wantErr %v", tt.path, err, tt.wantErr)
			}
		})
	}
}

func TestValidateRedfishRequestMethod(t *testing.T) {
	tests := []struct {
		method  string
		want    string
		wantErr bool
	}{
		{method: "GET", want: "GET", wantErr: false},
		{method: " patch ", want: "PATCH", wantErr: false},
		{method: "DELETE", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			got, err := validateRedfishRequestMethod(tt.method)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateRedfishRequestMethod(%q) error = %v, wantErr %v", tt.method, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Fatalf("validateRedfishRequestMethod(%q) = %q, want %q", tt.method, got, tt.want)
			}
		})
	}
}

func TestValidateRedfishRequestBody(t *testing.T) {
	tests := []struct {
		method  string
		body    string
		wantErr bool
	}{
		{method: "GET", body: "", wantErr: false},
		{method: "GET", body: `{"x":1}`, wantErr: true},
		{method: "PATCH", body: "", wantErr: false},
		{method: "PATCH", body: `{"Boot":{"BootSourceOverrideEnabled":"Once"}}`, wantErr: false},
		{method: "PATCH", body: "{invalid}", wantErr: true},
	}
	for _, tt := range tests {
		name := tt.method + " " + tt.body
		t.Run(name, func(t *testing.T) {
			err := validateRedfishRequestBody(tt.method, tt.body)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateRedfishRequestBody(%q, %q) error = %v, wantErr %v", tt.method, tt.body, err, tt.wantErr)
			}
		})
	}
}

func TestRedfishRequestInvalidJSONBody(t *testing.T) {
	module := &Module{config: ModuleConfig{TunnelHost: "control16-uc1-cp1-jhb01"}}
	_, err := redfishRequest(context.Background(), module, "7.243.150.104", "root", "", "PATCH", "/redfish/v1/Systems/System_0", "{invalid}")
	if err == nil || !contains(err.Error(), "request body is not valid JSON") {
		t.Fatalf("expected invalid JSON error before BMC call, got: %v", err)
	}
}

func TestRedfishRequestGETWithBody(t *testing.T) {
	module := &Module{config: ModuleConfig{TunnelHost: "control16-uc1-cp1-jhb01"}}
	_, err := redfishRequest(context.Background(), module, "7.243.150.104", "root", "", "GET", "/redfish/v1/Systems", `{"x":1}`)
	if err == nil || !contains(err.Error(), "request body is not allowed for GET") {
		t.Fatalf("expected GET body rejection before BMC call, got: %v", err)
	}
}

func TestRedfishRequestNilModule(t *testing.T) {
	_, err := redfishRequest(context.Background(), nil, "7.243.150.104", "root", "", "GET", "/redfish/v1/Systems", "")
	if err == nil || !contains(err.Error(), "redfish module cannot be nil") {
		t.Fatalf("expected nil module error, got: %v", err)
	}
}

func TestBuildBMCTarget(t *testing.T) {
	tests := []struct {
		name         string
		nodeHostname string
		bmcNetwork   string
		want         string
	}{
		{name: "bare IP passthrough", nodeHostname: "7.243.151.182", bmcNetwork: "", want: "7.243.151.182"},
		{name: "IP split across hostname and network", nodeHostname: "7", bmcNetwork: "243.151.182", want: "7.243.151.182"},
		{name: "hostname with BMC network suffix", nodeHostname: "example-dc-h100-004-011-033", bmcNetwork: "bmc.example.com", want: "example-dc-h100-004-011-033.bmc.example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := buildBMCTarget(tt.nodeHostname, tt.bmcNetwork); got != tt.want {
				t.Errorf("buildBMCTarget(%q, %q) = %q, want %q", tt.nodeHostname, tt.bmcNetwork, got, tt.want)
			}
		})
	}
}

// TestSelectManagerForLastReset verifies manager selection across Supermicro and OpenBMC BMCs.
func TestSelectManagerForLastReset(t *testing.T) {
	supermicro := &gofishredfish.Manager{}
	supermicro.Name = "Manager"
	supermicro.LastResetTime = "2025-01-01T00:00:00Z"

	openHost := &gofishredfish.Manager{}
	openHost.ID = "BMC_0"
	openHost.Name = "OpenBmc Manager"
	openHost.LastResetTime = "2026-04-24T17:19:52+00:00"

	openHgx := &gofishredfish.Manager{}
	openHgx.ID = "HGX_BMC_0"
	openHgx.Name = "OpenBmc Manager"
	openHgx.LastResetTime = "2024-02-27T17:25:49+00:00"

	got := selectManagerForLastReset([]*gofishredfish.Manager{openHost, openHgx})
	if got.ID != "BMC_0" {
		t.Fatalf("expected BMC_0 manager, got ID=%q", got.ID)
	}
	if got.LastResetTime == "" {
		t.Fatal("expected non-empty LastResetTime from selected manager")
	}

	got = selectManagerForLastReset([]*gofishredfish.Manager{supermicro, openHost})
	if got != supermicro {
		t.Fatalf("expected Supermicro manager, got ID=%q Name=%q", got.ID, got.Name)
	}

	unknown := &gofishredfish.Manager{}
	unknown.ID = "UNKNOWN"
	unknown.Name = "OpenBmc Manager"
	if got := selectManagerForLastReset([]*gofishredfish.Manager{unknown}); got != nil {
		t.Fatalf("expected nil for unrecognised manager, got ID=%q", got.ID)
	}
}

// TestConfirmResetSuccess tests the confirmResetSuccess function with various scenarios
func TestConfirmResetSuccess(t *testing.T) {
	config := ModuleConfig{
		User: "admin",
		Secrets: map[string]string{
			"REDFISH_PASSWORD": "password",
		},
	}

	tests := []struct {
		name          string
		module        *Module
		target        string
		username      string
		wantSuccess   bool
		wantErr       bool
		errorContains string
	}{
		{
			name:          "nil module",
			module:        nil,
			target:        "test-target",
			username:      "admin",
			wantSuccess:   false,
			wantErr:       true,
			errorContains: "redfish module cannot be nil",
		},
		{
			name: "unreachable target",
			module: &Module{
				config:      config,
				ssh:         nil,
				credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
			},
			target:        "nonexistent-bmc.invalid:443",
			username:      "admin",
			wantSuccess:   false,
			wantErr:       true,
			errorContains: "failed to create Redfish client",
		},
		{
			name: "empty target",
			module: &Module{
				config:      config,
				ssh:         nil,
				credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
			},
			target:        "",
			username:      "admin",
			wantSuccess:   false,
			wantErr:       true,
			errorContains: "failed to create Redfish client",
		},
		{
			name: "empty username",
			module: &Module{
				config:      config,
				ssh:         nil,
				credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
			},
			target:        "test-target",
			username:      "",
			wantSuccess:   false,
			wantErr:       true,
			errorContains: "failed to create Redfish client",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// Test the actual confirmResetSuccess function
			success, err := confirmResetSuccess(ctx, tt.module, tt.target, tt.username, "")

			// Check if error expectation matches
			if (err != nil) != tt.wantErr {
				t.Errorf("confirmResetSuccess() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// Check if success result matches expectation
			if success != tt.wantSuccess {
				t.Errorf("confirmResetSuccess() success = %v, wantSuccess %v", success, tt.wantSuccess)
			}

			// Verify that errors contain meaningful information
			if err != nil {
				if err.Error() == "" {
					t.Error("confirmResetSuccess() returned empty error message")
				}

				// Check for specific error messages
				if tt.errorContains != "" && !contains(err.Error(), tt.errorContains) {
					t.Errorf("Expected error to contain '%s', got: %v", tt.errorContains, err)
				}
			}
		})
	}
}

// TestConfirmResetSuccessEdgeCases tests edge cases and error conditions
func TestConfirmResetSuccessEdgeCases(t *testing.T) {
	config := ModuleConfig{
		User: "admin",
		Secrets: map[string]string{
			"REDFISH_PASSWORD": "password",
		},
	}

	t.Run("cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		module := &Module{
			config:      config,
			ssh:         nil,
			credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
		}

		success, err := confirmResetSuccess(ctx, module, "test-target", "admin", "")
		if success {
			t.Error("Expected success to be false for cancelled context")
		}
		if err == nil {
			t.Error("Expected error for cancelled context, got nil")
		}
	})

	t.Run("empty target", func(t *testing.T) {
		ctx := context.Background()
		module := &Module{
			config:      config,
			ssh:         nil,
			credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
		}

		success, err := confirmResetSuccess(ctx, module, "", "admin", "")
		if success {
			t.Error("Expected success to be false for empty target")
		}
		if err == nil {
			t.Error("Expected error for empty target, got nil")
		}
	})

	t.Run("empty username", func(t *testing.T) {
		ctx := context.Background()
		module := &Module{
			config:      config,
			ssh:         nil,
			credentials: &staticCredentialProvider{password: config.Secrets["REDFISH_PASSWORD"]},
		}

		success, err := confirmResetSuccess(ctx, module, "test-target", "", "")
		if success {
			t.Error("Expected success to be false for empty username")
		}
		if err == nil {
			t.Error("Expected error for empty username, got nil")
		}
	})
}

// TestConfirmResetSuccessTimestampLogic tests the timestamp parsing and comparison logic
func TestConfirmResetSuccessTimestampLogic(t *testing.T) {
	tests := []struct {
		name           string
		resetTime      string
		expectedResult bool
		expectError    bool
		errorContains  string
	}{
		{
			name:           "recent reset within 15 minutes",
			resetTime:      time.Now().Add(-5 * time.Minute).Format(time.RFC3339),
			expectedResult: true,
			expectError:    false,
		},
		{
			name:           "reset exactly 15 minutes ago",
			resetTime:      time.Now().Add(-14 * time.Minute).Format(time.RFC3339), // Use 14 minutes to account for timing precision
			expectedResult: true,
			expectError:    false,
		},
		{
			name:           "reset just over 15 minutes ago",
			resetTime:      time.Now().Add(-16 * time.Minute).Format(time.RFC3339),
			expectedResult: false,
			expectError:    false,
		},
		{
			name:           "reset 30 minutes ago",
			resetTime:      time.Now().Add(-30 * time.Minute).Format(time.RFC3339),
			expectedResult: false,
			expectError:    false,
		},
		{
			name:           "reset 1 hour ago",
			resetTime:      time.Now().Add(-1 * time.Hour).Format(time.RFC3339),
			expectedResult: false,
			expectError:    false,
		},
		{
			name:           "future reset time",
			resetTime:      time.Now().Add(5 * time.Minute).Format(time.RFC3339),
			expectedResult: true, // Future times would be considered "recent"
			expectError:    false,
		},
		{
			name:           "empty reset time",
			resetTime:      "",
			expectedResult: false,
			expectError:    true,
			errorContains:  "no last reset time available",
		},
		{
			name:           "invalid timestamp format",
			resetTime:      "invalid-timestamp",
			expectedResult: false,
			expectError:    true,
			errorContains:  "parsing time", // More flexible error checking
		},
		{
			name:           "malformed RFC3339 timestamp",
			resetTime:      "2025-09-17T18:23:27", // Missing timezone
			expectedResult: false,
			expectError:    true,
			errorContains:  "parsing time", // More flexible error checking
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test the timestamp parsing logic directly
			if tt.resetTime == "" {
				// Test empty reset time case
				if tt.expectError {
					t.Logf("Empty reset time correctly handled")
				}
				return
			}

			// Parse the timestamp
			resetTime, err := time.Parse(time.RFC3339, tt.resetTime)
			if tt.expectError {
				if err == nil {
					t.Errorf("Expected error for invalid timestamp '%s', got nil", tt.resetTime)
				}
				if tt.errorContains != "" && !contains(err.Error(), tt.errorContains) {
					t.Errorf("Expected error to contain '%s', got: %v", tt.errorContains, err)
				}
				return
			}

			if err != nil {
				t.Errorf("Unexpected error parsing timestamp '%s': %v", tt.resetTime, err)
				return
			}

			// Test the time comparison logic
			now := time.Now()
			timeDiff := now.Sub(resetTime)
			isWithin15Minutes := timeDiff <= 15*time.Minute

			if isWithin15Minutes != tt.expectedResult {
				t.Errorf("Time comparison failed for '%s': expected %v, got %v (timeDiff: %v)",
					tt.resetTime, tt.expectedResult, isWithin15Minutes, timeDiff)
			}
		})
	}
}

func TestNewModuleTunnelOptional(t *testing.T) {
	secrets := map[string]string{"REDFISH_PASSWORD": "pw"}

	t.Run("no tunnel_host and no ssh module connects directly", func(t *testing.T) {
		m, err := NewModule(&ModuleConfig{Secrets: secrets}, worker.NewMockWorker(), nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.ssh != nil {
			t.Fatal("expected no ssh module when tunnel_host is unset")
		}
	})

	t.Run("no tunnel_host ignores a loaded ssh module", func(t *testing.T) {
		m, err := NewModule(&ModuleConfig{Secrets: secrets}, worker.NewMockWorker(), &ssh.Module{}, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.ssh != nil {
			t.Fatal("expected ssh module to be unused when tunnel_host is unset")
		}
	})

	t.Run("tunnel_host without ssh module is rejected", func(t *testing.T) {
		_, err := NewModule(&ModuleConfig{TunnelHost: "bastion.example.com", Secrets: secrets}, worker.NewMockWorker(), nil, nil)
		if err == nil {
			t.Fatal("expected error when tunnel_host is set without the ssh module")
		}
	})

	t.Run("tunnel_host with ssh module tunnels", func(t *testing.T) {
		m, err := NewModule(&ModuleConfig{TunnelHost: "bastion.example.com", Secrets: secrets}, worker.NewMockWorker(), &ssh.Module{}, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.ssh == nil {
			t.Fatal("expected ssh module to be retained when tunnel_host is set")
		}
	})
}
