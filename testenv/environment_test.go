// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestEnvironmentExecutesAndReplaysFunction(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	env, err := New(ctx, slogt.New(t), Config{
		TestName: t.Name(),
		MockDB:   true,
		Scripts:  map[string]string{"function_test.star": "def succeed():\n    return 7\ndef fail():\n    return 1 // 0\n"},
	})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	result, run, err := ExecuteStarlarkFunction[int](env, "function_test.star", "succeed", nil)
	if err != nil {
		t.Fatal(err)
	}
	if result != 7 {
		t.Fatalf("result = %d, want 7", result)
	}
	if replayErr := env.ReplayExecuteFunctionWorkflow(run); replayErr != nil {
		t.Fatal(replayErr)
	}
	legacy, _, err := ExecuteStarlarkFunction[any](env, "function_test.star", "succeed", nil)
	if err != nil || legacy != float64(7) {
		t.Fatalf("legacy untyped result = %T(%v), %v", legacy, legacy, err)
	}
	durable, durableRun, err := ExecuteStarlarkFunctionDurable(env, "function_test.star", "succeed", nil)
	if err != nil || durable.Value != int64(7) {
		t.Fatalf("durable result = %T(%v), %v", durable.Value, durable.Value, err)
	}
	if replayErr := env.ReplayExecuteFunctionWorkflow(durableRun); replayErr != nil {
		t.Fatal(replayErr)
	}
	// Only the durable run, which script tests use, waits as long as the environment.
	for workflowID, expected := range map[string]struct {
		workflowType string
		runTimeout   time.Duration
	}{
		run.GetID():        {executeFunctionWorkflowName, time.Minute},
		durableRun.GetID(): {executeFunctionDurableWorkflowName, 0},
	} {
		description, describeErr := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, workflowID, "")
		if describeErr != nil {
			t.Fatal(describeErr)
		}
		if got := description.WorkflowExecutionInfo.Type.Name; got != expected.workflowType {
			t.Fatalf("workflow type = %s, want %s", got, expected.workflowType)
		}
		if got := description.ExecutionConfig.WorkflowRunTimeout.AsDuration(); got != expected.runTimeout {
			t.Fatalf("%s run timeout = %s, want %s", expected.workflowType, got, expected.runTimeout)
		}
		// Functions run under the default tenant, as Remediation Orchestrator's own function calls do.
		var tenantUUID string
		if decodeErr := converter.GetDefaultDataConverter().FromPayload(description.WorkflowExecutionInfo.SearchAttributes.GetIndexedFields()[workflowexec.SearchAttributeTenantUUID], &tenantUUID); decodeErr != nil {
			t.Fatal(decodeErr)
		}
		if tenantUUID != tenant.DefaultTenantUUID.String() {
			t.Fatalf("%s tenant = %q, want %s", expected.workflowType, tenantUUID, tenant.DefaultTenantUUID)
		}
	}
	if _, _, scriptErr := ExecuteStarlarkFunctionDurable(env, "function_test.star", "fail", nil); scriptErr == nil || !strings.Contains(scriptErr.Error(), "floored division by zero") {
		t.Fatalf("expected durable script failure, got %v", scriptErr)
	}
	if _, _, scriptErr := ExecuteStarlarkFunction[int](env, "function_test.star", "fail", nil); scriptErr == nil || !strings.Contains(scriptErr.Error(), "floored division by zero") {
		t.Fatalf("expected script failure, got %v", scriptErr)
	}
	cancel()
	if env.Context().Err() != context.Canceled {
		t.Fatal("environment did not inherit caller cancellation")
	}
	if closeErr := env.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
}

func TestSeedScriptsRefreshesChangedDependencies(t *testing.T) {
	scripts := map[string]string{
		"caller.star":    "load(\"lib/value.star\", \"value\")\ndef read():\n    return value\n",
		"lib/value.star": "value = 1\n",
	}
	env, setupErr := New(t.Context(), slogt.New(t), Config{TestName: t.Name(), MockDB: true, Scripts: scripts})
	if env != nil {
		t.Cleanup(func() {
			if err := env.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	if setupErr != nil {
		t.Fatal(setupErr)
	}

	if err := env.SeedScripts(scripts); err != nil {
		t.Fatal(err)
	}
	for name := range scripts {
		versions, err := env.Store.GetAllScripts(t.Context(), name)
		if err != nil || len(versions) != 1 {
			t.Fatalf("unchanged %s has %d versions, want 1, error = %v", name, len(versions), err)
		}
	}

	// An unchanged caller must pick up a dependency updated outside its fixture set.
	if err := env.SeedScripts(map[string]string{"lib/value.star": "value = 2\n"}); err != nil {
		t.Fatal(err)
	}
	if err := env.SeedScripts(map[string]string{"caller.star": scripts["caller.star"]}); err != nil {
		t.Fatal(err)
	}
	result, _, err := ExecuteStarlarkFunction[int](env, "caller.star", "read", nil)
	if err != nil || result != 2 {
		t.Fatalf("caller returned %d, want 2, error = %v", result, err)
	}
}

func TestEnvironmentCleansAbortedInitialization(t *testing.T) {
	for _, mode := range []string{"panic", "goexit", "http-panic", "http-goexit"} {
		t.Run(mode, func(t *testing.T) {
			var partial *Environment
			var setupErr error
			var recovered any
			var listener net.Listener
			if mode == "http-panic" {
				var err error
				listener, err = net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = listener.Close() })
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { recovered = recover() }()
				abort := func(env *Environment) error {
					partial = env
					if strings.HasSuffix(mode, "panic") {
						panic("setup aborted")
					}
					// Fatal and Skip also abort through runtime.Goexit.
					runtime.Goexit()
					return nil
				}
				cfg := Config{TestName: t.Name(), MockDB: true, HTTPListener: listener}
				if strings.HasPrefix(mode, "http-") {
					cfg.SetupEnvBeforeServerListenHook = func(env *Environment) { _ = abort(env) }
				} else {
					cfg.SetupEnvBeforeWorkerStartHook = abort
				}
				_, setupErr = New(t.Context(), slogt.New(t), cfg)
			}()
			<-done
			if partial == nil {
				t.Fatalf("did not reach setup hook: %v", setupErr)
			}
			t.Cleanup(func() {
				if err := partial.Close(); err != nil {
					t.Error(err)
				}
			})
			if strings.HasSuffix(mode, "panic") && recovered != "setup aborted" {
				t.Errorf("panic changed or was swallowed: %v", recovered)
			}
			if strings.HasSuffix(mode, "goexit") && recovered != nil {
				t.Errorf("Goexit turned into a panic: %v", recovered)
			}
			if partial.Context().Err() != context.Canceled {
				t.Error("aborted environment context was not canceled")
			}
			if listener != nil {
				connection, err := net.Dial("tcp", listener.Addr().String())
				if err == nil {
					connection.Close()
					t.Error("supplied listener remains open after aborted HTTP setup")
				}
			}
		})
	}
}

func TestEnvironmentCleansPartialInitialization(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	simulator := &invalidConfigSimulator{}
	env, err := New(t.Context(), slogt.New(t), Config{
		TestName: t.Name(), MockDB: true,
		HTTPListener: listener,
		Simulators:   map[string]Simulator{"example": simulator},
	})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err == nil {
		t.Fatal("expected invalid configuration error")
	}
	if simulator.address == "" {
		t.Fatal("simulator never started")
	}
	conn, dialErr := net.Dial("tcp", simulator.address)
	if dialErr == nil {
		conn.Close()
		t.Fatal("simulator still accepts connections after failed initialization")
	}
	conn, dialErr = net.Dial("tcp", listener.Addr().String())
	if dialErr == nil {
		conn.Close()
		t.Fatal("owned HTTP listener still accepts connections after failed initialization")
	}
}

type invalidConfigSimulator struct{ address string }

func (s *invalidConfigSimulator) Start(ctx context.Context) (string, string, func() error, error) {
	address, closeServer, err := StartHTTP(ctx, http.NotFoundHandler())
	s.address = address
	return "example", "invalid = [", closeServer, err
}

func TestHTTPSetupPreservesRegisteredCleanup(t *testing.T) {
	for _, supplied := range []bool{false, true} {
		t.Run(fmt.Sprint(supplied), func(t *testing.T) {
			cfg := Config{TestName: t.Name(), MockDB: true}
			if supplied {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = listener.Close() })
				cfg.HTTPListener = listener
			}
			cleaned := false
			cfg.SetupEnvBeforeServerListenHook = func(env *Environment) {
				env.cleanups = append(env.cleanups, func() error { cleaned = true; return nil })
			}
			env, err := New(t.Context(), slogt.New(t), cfg)
			if env != nil {
				t.Cleanup(func() {
					if closeErr := env.Close(); closeErr != nil {
						t.Error(closeErr)
					}
				})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := env.Close(); err != nil {
				t.Error(err)
			}
			if !cleaned {
				t.Error("HTTP setup discarded a registered cleanup")
			}
		})
	}
}

func TestCloseClosesConnectionsWithoutRequests(t *testing.T) {
	env, err := New(t.Context(), slogt.New(t), Config{TestName: t.Name(), MockDB: true})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", strings.TrimPrefix(env.ServerURL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := env.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentOwnsFreshDatabase(t *testing.T) {
	directory := t.TempDir()
	cfg, err := dbtest.PostgresConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	cfg.TempDir = directory
	env, err := New(t.Context(), slogt.New(t), Config{TestName: t.Name(), PostgreSQL: cfg, TempDir: directory})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if err = env.Pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = env.Store.GetAllScriptNames(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = env.Close(); err != nil {
		t.Fatal(err)
	}
	if err = env.Pool.Ping(t.Context()); err == nil {
		t.Fatal("database pool remains usable after Close")
	}
	if _, err = env.Store.GetAllScriptNames(t.Context()); err == nil {
		t.Fatal("store remains usable after Close")
	}
	conn, dialErr := net.Dial("tcp", env.TemporalService.GetAddress())
	if dialErr == nil {
		conn.Close()
		t.Fatal("owned Temporal server still accepts connections after Close")
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("cleanup left %v", entries)
	}
}

func TestEnvironmentRetainsFailedInitializationCleanupWithoutServices(t *testing.T) {
	startupErr := errors.New("injected application startup failure")
	cleanupErr := errors.New("transient application cleanup failure")
	attempts, completed := 0, 0
	env, startErr := New(t.Context(), slogt.New(t), Config{
		TestName: t.Name(), MockDB: true,
		SetupEnvBeforeWorkerStartHook: func(env *Environment) error {
			env.cleanups = append(env.cleanups,
				func() error { completed++; return nil },
				func() error {
					attempts++
					if attempts == 1 {
						return cleanupErr
					}
					return nil
				},
			)
			return startupErr
		},
	})
	if env == nil {
		t.Fatalf("failed cleanup lost its retry handle: %v", startErr)
	}
	t.Cleanup(func() {
		if err := env.Close(); err != nil {
			t.Error(err)
		}
	})
	if !errors.Is(startErr, startupErr) || !errors.Is(startErr, cleanupErr) || attempts != 1 || completed != 1 {
		t.Fatalf("startup error=%v cleanup attempts=%d completed=%d", startErr, attempts, completed)
	}
	if env.closed || env.Context().Err() != context.Canceled {
		t.Fatal("failed constructor handle is not canceled and awaiting cleanup")
	}
	if err := env.Close(); err != nil {
		t.Fatal(err)
	}
	if !env.closed || attempts != 2 || completed != 1 {
		t.Fatalf("retry cleanup: closed=%v attempts=%d completed=%d", env.closed, attempts, completed)
	}
	if err := env.Close(); err != nil || attempts != 2 || completed != 1 {
		t.Fatalf("repeated cleanup: error=%v attempts=%d completed=%d", err, attempts, completed)
	}
}
