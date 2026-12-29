// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

type fixedToken string

func (token fixedToken) Token(context.Context) (string, error) {
	return string(token), nil
}

func TestWaitForOperationStopsAtProviderOutcome(t *testing.T) {
	const activityName = "launchlayer/get_operation"
	args := operationArgs{InstanceID: "instance-123", OperationID: "restart-001"}
	for _, test := range []struct {
		name      string
		statuses  []string
		wantReads int
		timeout   time.Duration
	}{
		{name: "restart completed", statuses: []string{"QUEUED", "RUNNING", "SUCCEEDED"}, wantReads: 3, timeout: time.Minute},
		{name: "unknown outcome stops polling", statuses: []string{"RUNNING", "NEEDS_ATTENTION"}, wantReads: 2, timeout: time.Minute},
		{name: "queued operation times out", statuses: []string{"QUEUED"}, wantReads: 1, timeout: time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			reads := 0
			read := func(_ context.Context, got operationArgs) (*Operation, error) {
				if got != args {
					t.Errorf("operation = %+v, want %+v", got, args)
				}
				status := test.statuses[min(reads, len(test.statuses)-1)]
				reads++
				return &Operation{InstanceID: got.InstanceID, OperationID: got.OperationID, Status: status}, nil
			}
			env.RegisterActivityWithOptions(read, activity.RegisterOptions{Name: activityName})
			mod := &module{getOperation: temporalutil.NewExecuteActivityFunc(ModuleName, "get_operation", read, temporalutil.DefaultFastTimeout)}
			env.ExecuteWorkflow(func(ctx workflow.Context) (*Operation, error) {
				return mod.waitForOperation(ctx, args, test.timeout)
			})
			if reads != test.wantReads {
				t.Errorf("status reads = %d, want %d", reads, test.wantReads)
			}
			err := env.GetWorkflowError()
			if test.timeout == time.Second {
				if err == nil || !strings.Contains(err.Error(), "timed out waiting") {
					t.Fatalf("workflow error = %v, want wait timeout", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var result Operation
			if err = env.GetWorkflowResult(&result); err != nil || result.Status != test.statuses[len(test.statuses)-1] {
				t.Fatalf("workflow result = %+v, %v", result, err)
			}
		})
	}
}

func TestResolveInstanceByHardware(t *testing.T) {
	for _, test := range []struct {
		name    string
		args    resolveInstanceArgs
		records string
		wantErr string
	}{
		{
			name: "serial skips terminated instance",
			args: resolveInstanceArgs{Serial: "SN-42"},
			records: `{"instance_id":"old","serial":"SN-42","status":"TERMINATED"},
				{"instance_id":"current","owner":{"org_id":"test-org"},"serial":"SN-42","status":"RUNNING"}`,
		},
		{
			name:    "machine ID matches failed instance",
			args:    resolveInstanceArgs{MachineID: "machine-42"},
			records: `{"instance_id":"current","owner":{"org_id":"test-org"},"machine_id":"machine-42","status":"FAILED"}`,
		},
		{
			name: "overlapping allocations are ambiguous",
			args: resolveInstanceArgs{MachineID: "machine-42"},
			records: `{"instance_id":"old","owner":{"org_id":"test-org"},"machine_id":"machine-42","status":"TERMINATING"},
				{"instance_id":"current","owner":{"org_id":"test-org"},"machine_id":"machine-42","status":"RUNNING"}`,
			wantErr: "multiple LaunchLayer instances",
		},
		{
			name:    "matching hardware outside the profile organization",
			args:    resolveInstanceArgs{Serial: "SN-42"},
			records: `{"instance_id":"foreign","serial":"SN-42","status":"RUNNING","owner":{"org_id":"other-org"}}`,
			wantErr: "instance organization does not match",
		},
		{
			name:    "missing hardware does not select a VM",
			args:    resolveInstanceArgs{Serial: "SN-42"},
			records: `{"instance_id":"vm","status":"RUNNING"}`,
			wantErr: "no LaunchLayer instance",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Method + " " + r.URL.RequestURI(); got != "GET /v1/instances?org_id=test-org" {
					t.Errorf("request = %q", got)
				}
				io.WriteString(w, `{"instances":[`+test.records+`]}`)
			}))
			t.Cleanup(server.Close)
			api := newClient(profileConfig{BaseURL: server.URL, OrgID: "test-org"}, fixedToken("test-token"))
			got, err := api.resolveInstance(t.Context(), test.args)
			if test.wantErr != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || !appErr.NonRetryable() || !strings.Contains(appErr.Message(), test.wantErr) {
					t.Fatalf("resolveInstance() error = %v, want non-retryable %q", err, test.wantErr)
				}
				return
			}
			if err != nil || got.InstanceID != "current" {
				t.Fatalf("resolveInstance() = %+v, %v, want current", got, err)
			}
			healthStale, err := got.Attrs()["health_stale"].ToStarValue(nil, "health_stale")
			if err != nil || healthStale.String() != "True" {
				t.Errorf("health_stale without an observation = %v, %v, want True", healthStale, err)
			}
		})
	}
}

func TestComputeLifecycleContractWithSSA(t *testing.T) {
	const (
		instanceID   = "instance-123"
		operationID  = "restart-001"
		orgID        = "test-org"
		token        = "test-token"
		instanceURL  = "/compute/v1/instances/" + instanceID
		operationURL = instanceURL + "/operations/" + operationID + "?org_id=" + orgID
		clientID     = "test-client"
		clientSecret = "test-secret"
		scope        = "test-scope"
	)
	requests := make(chan string, 8)
	var tokenRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			tokenRequests.Add(1)
			id, secret, ok := r.BasicAuth()
			if !ok || id != clientID || secret != clientSecret {
				t.Error("SSA token request lacks expected HTTP Basic credentials")
			}
			if err := r.ParseForm(); err != nil || r.Method != http.MethodPost ||
				r.PostForm.Get("grant_type") != "client_credentials" || r.PostForm.Get("scope") != scope {
				t.Errorf("invalid SSA client-credentials request: %s, %v", r.Method, err)
			}
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"access_token":"test-token","token_type":"Bearer","expires_in":900}`)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			t.Errorf("Authorization = %q", got)
		}
		requests <- r.Method + " " + r.URL.RequestURI()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == instanceURL:
			io.WriteString(w, `{"instance_id":"instance-123","machine_id":"machine-42","serial":"SN-42","instance_type":"test-compute-shape","status":"RUNNING","health":{"state":"DEGRADED","provider_state":"Ready","observed_at":"2026-09-28T14:05:00Z"},"health_stale":false,"owner":{"org_id":"test-org"}}`)
		case r.Method == http.MethodPut:
			var payload map[string]string
			want := map[string]string{"action": "RESTART", "reason": "kernel hang"}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || !reflect.DeepEqual(payload, want) {
				t.Errorf("PUT body = %v, error = %v, want %v", payload, err, want)
			}
			if got := r.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q", got)
			}
			if len(requests) == 2 {
				w.WriteHeader(http.StatusAccepted)
				io.WriteString(w, `{"instance_id":"instance-123","operation_id":"restart-001","action":"RESTART","status":"QUEUED"}`)
				return
			}
			io.WriteString(w, `{"instance_id":"instance-123","operation_id":"restart-001","action":"RESTART","status":"SUCCEEDED"}`)
		default:
			io.WriteString(w, `{"instance_id":"instance-123","operation_id":"restart-001","action":"RESTART","status":"NEEDS_ATTENTION","stage":"DELIVERY_UNCONFIRMED","error_code":"delivery_unconfirmed","retryable":false}`)
		}
	}))
	t.Cleanup(server.Close)
	secretPath := filepath.Join(t.TempDir(), "client_secret")
	w := workertest.NewRecordingWorker()
	api, err := clientForProfile(profileConfig{
		BaseURL: server.URL + "/compute/", OrgID: orgID, SSATokenURL: server.URL + "/token",
		ClientID: clientID, ClientSecretPath: secretPath, Scope: scope,
	})
	if err != nil {
		t.Fatalf("construct module before the worker secret is available: %v", err)
	}
	newModule(w, func(context.Context) (*client, error) { return api, nil })
	if writeErr := os.WriteFile(secretPath, []byte(clientSecret+"\n"), 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	getInstance := w.Activities["launchlayer/get_instance"].(func(context.Context, instanceArgs) (*Instance, error))
	submitOperation := w.Activities["launchlayer/submit_operation"].(func(context.Context, submitArgs) (*Operation, error))
	getOperation := w.Activities["launchlayer/get_operation"].(func(context.Context, operationArgs) (*Operation, error))
	ctx := t.Context()

	instance, err := getInstance(ctx, instanceArgs{InstanceID: instanceID})
	if err != nil || instance.Serial != "SN-42" || instance.MachineID != "machine-42" ||
		instance.Health == nil || instance.Health.State != "DEGRADED" || instance.HealthStale {
		t.Fatalf("getInstance() = %+v, %v", instance, err)
	}
	instanceType, err := instance.Attrs()["instance_type"].ToStarValue(nil, "instance_type")
	if err != nil || instanceType.String() != `"test-compute-shape"` {
		t.Errorf("instance_type = %v, %v, want test-compute-shape", instanceType, err)
	}
	providerState, err := instance.Health.Attrs()["provider_state"].ToStarValue(nil, "provider_state")
	if err != nil || providerState.String() != `"Ready"` {
		t.Errorf("provider_state = %v, %v, want Ready", providerState, err)
	}
	healthStale, err := instance.Attrs()["health_stale"].ToStarValue(nil, "health_stale")
	if err != nil || healthStale.String() != "False" {
		t.Errorf("health_stale with a fresh observation = %v, %v, want False", healthStale, err)
	}

	args := operationArgs{InstanceID: instanceID, OperationID: operationID}
	submission := submitArgs{Operation: args, Request: operationRequest{Action: "RESTART", Reason: "kernel hang"}}
	for _, want := range []string{"QUEUED", "SUCCEEDED"} {
		got, submitErr := submitOperation(ctx, submission)
		if submitErr != nil || got.Status != want {
			t.Fatalf("submitOperation() = %+v, %v, want status %s", got, submitErr, want)
		}
		retryable, attrErr := got.Attrs()["retryable"].ToStarValue(nil, "retryable")
		if attrErr != nil || retryable.String() != "None" {
			t.Fatalf("omitted retry hint = %v, %v, want None", retryable, attrErr)
		}
	}

	operation, err := getOperation(ctx, args)
	if err != nil || operation.Status != "NEEDS_ATTENTION" || operation.ErrorCode != "delivery_unconfirmed" {
		t.Fatalf("getOperation() = %+v, %v", operation, err)
	}
	retryable, attrErr := operation.Attrs()["retryable"].ToStarValue(nil, "retryable")
	if attrErr != nil || retryable.String() != "False" {
		t.Fatalf("explicit retry hint = %v, %v, want False", retryable, attrErr)
	}
	close(requests)
	var got []string
	for request := range requests {
		got = append(got, request)
	}
	want := []string{"GET " + instanceURL, "PUT " + operationURL, "PUT " + operationURL, "GET " + operationURL}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("requests = %v, want %v", got, want)
	}
	if got := tokenRequests.Load(); got != 1 {
		t.Fatalf("SSA requests = %d, want one cached token across Compute calls", got)
	}
}

func TestComputeOperationRefusal(t *testing.T) {
	for _, test := range []struct {
		name         string
		status       int
		body         string
		want         string
		nonRetryable bool
	}{
		{
			name:         "unsupported action",
			status:       http.StatusConflict,
			body:         `{"error_code":"unsupported_action","detail":"VM cannot perform POWER_CYCLE"}`,
			want:         `LaunchLayer PUT request returned HTTP 409 ("unsupported_action")`,
			nonRetryable: true,
		},
		{
			name:   "request timeout",
			status: http.StatusRequestTimeout,
			want:   "LaunchLayer PUT request returned HTTP 408",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(test.status)
				io.WriteString(w, test.body)
			}))
			t.Cleanup(server.Close)
			api := newClient(profileConfig{BaseURL: server.URL, OrgID: "test-org"}, fixedToken("test-token"))
			_, err := api.submitOperation(t.Context(), submitArgs{
				Operation: operationArgs{InstanceID: "instance-123", OperationID: "cycle-001"},
				Request:   operationRequest{Action: "POWER_CYCLE", Reason: "host unresponsive"},
			})
			var appErr *temporal.ApplicationError
			if test.nonRetryable {
				if !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Message() != test.want {
					t.Fatalf("error = %v, want non-retryable %q", err, test.want)
				}
				return
			}
			if err == nil || errors.As(err, &appErr) || err.Error() != test.want {
				t.Fatalf("error = %v, want retryable %q", err, test.want)
			}
		})
	}
}

func TestSSAExchangeFailures(t *testing.T) {
	for _, test := range []struct {
		name     string
		status   int
		secret   string
		want     string
		wantType string
	}{
		{name: "missing secret file", want: "LaunchLayer SSA client secret file could not be read", wantType: "LaunchLayerSSAConfiguration"},
		{name: "whitespace-only secret file", secret: " \n", want: "LaunchLayer SSA client secret file is empty", wantType: "LaunchLayerSSAConfiguration"},
		{name: "credentials rejected", status: http.StatusUnauthorized, secret: "test-secret", want: "LaunchLayer SSA token endpoint returned HTTP 401", wantType: "LaunchLayerSSATokenRejected"},
		{name: "endpoint unavailable", status: http.StatusServiceUnavailable, secret: "test-secret", want: "LaunchLayer SSA token endpoint returned HTTP 503"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if test.status == 0 || r.URL.Path != "/token" {
					t.Error("unexpected HTTP request after SSA failure")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.WriteHeader(test.status)
				io.WriteString(w, "private upstream response")
			}))
			t.Cleanup(server.Close)
			secretPath := filepath.Join(t.TempDir(), "client_secret")
			if test.secret != "" {
				if err := os.WriteFile(secretPath, []byte(test.secret), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			w := workertest.NewRecordingWorker()
			api, err := clientForProfile(profileConfig{
				BaseURL: server.URL, OrgID: "test-org", SSATokenURL: server.URL + "/token",
				ClientID: "test-client", ClientSecretPath: secretPath, Scope: "test-scope",
			})
			if err != nil {
				t.Fatal(err)
			}
			newModule(w, func(context.Context) (*client, error) { return api, nil })
			getInstance := w.Activities["launchlayer/get_instance"].(func(context.Context, instanceArgs) (*Instance, error))
			_, err = getInstance(t.Context(), instanceArgs{InstanceID: "instance-123"})
			if err == nil || strings.Contains(err.Error(), "private upstream response") {
				t.Fatalf("expected a sanitized SSA error, got %v", err)
			}
			var appErr *temporal.ApplicationError
			if test.wantType == "" {
				if errors.As(err, &appErr) || err.Error() != test.want {
					t.Fatalf("error = %v, want retryable %q", err, test.want)
				}
				return
			}
			if !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != test.wantType || appErr.Message() != test.want {
				t.Fatalf("error = %v, want non-retryable %s with message %q", err, test.wantType, test.want)
			}
		})
	}
}

func TestInvalidOperationDoesNotContactCompute(t *testing.T) {
	api := newClient(profileConfig{}, nil)
	args := operationArgs{InstanceID: "instance-123", OperationID: "restart-001"}
	for _, test := range []struct {
		name string
		call func(context.Context) (*Operation, error)
	}{
		{
			name: "invalid retry key",
			call: func(ctx context.Context) (*Operation, error) {
				return api.getOperation(ctx, operationArgs{InstanceID: args.InstanceID, OperationID: "../other"})
			},
		},
		{
			name: "missing power action reason",
			call: func(ctx context.Context) (*Operation, error) {
				return api.submitOperation(ctx, submitArgs{Operation: args, Request: operationRequest{Action: "POWER_CYCLE", Reason: "  "}})
			},
		},
		{
			name: "enter maintenance is outside breakfix scope",
			call: func(ctx context.Context) (*Operation, error) {
				return api.submitOperation(ctx, submitArgs{Operation: args, Request: operationRequest{Action: "ENTER_MAINTENANCE", Reason: "hardware fault"}})
			},
		},
		{
			name: "exit maintenance is outside breakfix scope",
			call: func(ctx context.Context) (*Operation, error) {
				return api.submitOperation(ctx, submitArgs{Operation: args, Request: operationRequest{Action: "EXIT_MAINTENANCE", Reason: "repair complete"}})
			},
		},
		{
			name: "power off is outside breakfix scope",
			call: func(ctx context.Context) (*Operation, error) {
				return api.submitOperation(ctx, submitArgs{Operation: args, Request: operationRequest{Action: "POWER_OFF", Reason: "hardware fault"}})
			},
		},
		{
			name: "reimage is outside breakfix scope",
			call: func(ctx context.Context) (*Operation, error) {
				return api.submitOperation(ctx, submitArgs{Operation: args, Request: operationRequest{Action: "REIMAGE"}})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := test.call(t.Context())
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != "LaunchLayerInvalidRequest" {
				t.Fatalf("error = %v, want local non-retryable validation error", err)
			}
		})
	}
}
