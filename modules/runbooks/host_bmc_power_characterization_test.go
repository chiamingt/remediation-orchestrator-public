// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

type bmcTraceRegistry struct {
	*noderegistry.MockNodeRegistry
	get func(workflow.Context, string) (*noderegistry.DatacenterNode, error)
}

func (r *bmcTraceRegistry) GetNode(ctx workflow.Context, id string) (*noderegistry.DatacenterNode, error) {
	return r.get(ctx, id)
}

type bmcTraceFlags struct {
	*featureflags.MockFeatureFlags
	poll func(workflow.Context, string) error
}

func (f *bmcTraceFlags) PollUntilFlagDisabled(ctx workflow.Context, name string) error {
	return f.poll(ctx, name)
}

func bmcRunOperation(ctx workflow.Context, m *Module, c *ClusterConfig, op string) (any, error) {
	switch op {
	case "cold":
		return bmcResetImpl(ctx, m, &BmcResetArgs{config: c, nodeID: "node-1"})
	case "cycle":
		return powerCycleNodeImpl(ctx, m, &PowerCycleNodeArgs{config: c, nodeID: "node-1"})
	case "reset":
		return powerResetNode(ctx, m, &PowerResetNodeArgs{config: c, nodeID: "node-1"})
	case "get":
		return getPowerStateImpl(ctx, m, &GetPowerStateArgs{config: c, nodeID: "node-1"})
	case "set":
		return setPowerStateImpl(ctx, m, &SetPowerStateArgs{config: c, nodeID: "node-1", State: "On"})
	case "offline":
		return verifyBmcOfflineImpl(ctx, m, &VerifyBmcOfflineArgs{config: c, nodeID: "node-1"})
	case "online":
		return verifyBmcOnlineImpl(ctx, m, &VerifyBmcOnlineArgs{config: c, nodeID: "node-1"})
	default:
		panic(op)
	}
}

func TestHostBMCPowerPasswordStrictSequence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, output string
		fail         int
		transport    bool
		exit         int
		want         string
		calls        int
	}{
		{name: "trimmed numeric account", output: " 7\n", calls: 3},
		{name: "lookup exit ignored", output: "7", fail: 1, exit: 9, calls: 3},
		{name: "empty account", want: "PW Reset: Failed to read BMC account user ID", calls: 1},
		{name: "whitespace account", output: " \n\t", want: "PW Reset: Failed to read BMC account user ID", calls: 1},
		{name: "lookup transport", fail: 1, transport: true, want: "executing ipmitool command: transport", calls: 1},
		{name: "reset transport", output: "7", fail: 2, transport: true, want: "executing ipmitool command: transport", calls: 2},
		{name: "enable transport", output: "7", fail: 3, transport: true, want: "executing ipmitool command: transport", calls: 3},
		{name: "reset exit", output: "7", fail: 2, exit: 1, want: "PW Reset: Failed to set BMC account password", calls: 2},
		{name: "enable exit", output: "7", fail: 3, exit: 1, want: "PW Reset: Failed to enable BMC account", calls: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			calls := 0
			sentinel := errors.New("transport")
			want := []command.ExecuteCommandArgs{
				{NodeID: "node-1", Command: `sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep operator | awk '{print $1}'`, Args: []string{}},
				{NodeID: "node-1", Command: "sudo", Args: []string{"ipmitool", "-L", "OPERATOR", "user", "set", "password", "7", "$REDFISH_PASSWORD"}, Environment: map[string]string{"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}"}},
				{NodeID: "node-1", Command: "sudo", Args: []string{"ipmitool", "-L", "OPERATOR", "user", "enable", "7"}},
			}
			e := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				if calls >= tc.calls || !reflect.DeepEqual(a, want[calls]) {
					t.Errorf("unexpected command %d: %+v", calls, a)
					return nil, errors.New("unexpected command")
				}
				calls++
				if calls == tc.fail && tc.transport {
					return nil, sentinel
				}
				r := &command.ExecuteCommandResult{Stdout: tc.output}
				if calls == tc.fail {
					r.ExitCode = tc.exit
				}
				return r, nil
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				r, err := bmcPasswordResetProdRunbook(ctx, &Module{command: e}, &bmcPasswordResetArgs{config: bmcPowerConfig(), nodeID: "node-1"})
				got := ""
				if err != nil {
					got = err.Error()
				}
				if got != tc.want || (r == nil) != (tc.want != "") {
					t.Errorf("result=%v error=%q want=%q", r, got, tc.want)
				}
				if tc.transport && !errors.Is(err, sentinel) {
					t.Errorf("transport cause lost: %v", err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if calls != tc.calls {
				t.Errorf("calls=%d want=%d", calls, tc.calls)
			}
		})
	}
}

func TestHostBMCPowerCallbackCapture(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"cold", "cycle", "reset"} {
		t.Run(op, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			c := bmcPowerConfig()
			var trace []string
			selections := 0
			mutate := func(tag string) { c.BmcNetwork = tag + ".example.test"; c.BmcRedfishUser = tag }
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { trace = append(trace, "sleep "+d.String()) })
			e := &mockCommandModule{executeCommandFunc: unexpectedCommand, waitForResponseFunc: unexpectedWaitForResponse}
			e.executeCommandFunc = func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				if a.Command == "cat" {
					trace = append(trace, "uptime")
					return &command.ExecuteCommandResult{Stdout: "0 0"}, nil
				}
				tail := a.Args[len(a.Args)-1]
				trace = append(trace, tail)
				tag := fmt.Sprintf("control%d", selections)
				if op == "reset" {
					tag = "flag"
				}
				want := command.ExecuteCommandArgs{NodeID: fmt.Sprintf("control-%d", selections), Command: "sudo", Args: []string{"ipmitool", "-H", fmt.Sprintf("'host%d.example.test.%s.example.test'", selections, tag), "-U", tag, "-P", "$REDFISH_PASSWORD", "-L", "OPERATOR"}, Environment: map[string]string{"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}"}}
				if tail == "cold" {
					want.Args = append(want.Args, "mc", "reset", "cold")
				} else {
					want.Args = append(want.Args, "chassis", "power", tail)
				}
				if !reflect.DeepEqual(a, want) {
					t.Errorf("capture command=%+v want=%+v", a, want)
				}
				mutate("after-" + tail)
				return &command.ExecuteCommandResult{}, nil
			}
			e.waitForResponseFunc = func(_ workflow.Context, a command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
				trace = append(trace, "wait")
				return &command.WaitForResponseResult{Reachable: true}, nil
			}
			m := bmcPowerModule(e)
			m.featureFlags = &bmcTraceFlags{poll: func(ctx workflow.Context, name string) error {
				if name != featureflags.NoPowerOpsFlag {
					t.Error(name)
				}
				trace = append(trace, "flag")
				mutate("flag")
				return nil
			}}
			m.nodeRegistry = &bmcTraceRegistry{get: func(_ workflow.Context, id string) (*noderegistry.DatacenterNode, error) {
				selections++
				trace = append(trace, "registry")
				mutate("registry")
				if id != "node-1" {
					t.Error(id)
				}
				return &noderegistry.DatacenterNode{Hostname: fmt.Sprintf("host%d.example.test", selections)}, nil
			}}
			m.getControlHostImpl = func(_ workflow.Context, _ *Module, a *getControlHostArgs) (*getControlHostResult, error) {
				trace = append(trace, "control")
				if a.config != c {
					t.Error("config identity lost")
				}
				mutate(fmt.Sprintf("control%d", selections))
				return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: fmt.Sprintf("control-%d", selections)}}, nil
			}
			m.bmcPasswordResetImpl = func(_ workflow.Context, _ *Module, a *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
				trace = append(trace, "password")
				if a.config != c || a.nodeID != "node-1" {
					t.Error("password arguments changed")
				}
				mutate("password")
				return nil, errors.New("best effort")
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error { _, err := bmcRunOperation(ctx, m, c, op); return err })
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			want := map[string][]string{"cold": {"password", "registry", "control", "cold", "sleep 1ms"}, "reset": {"flag", "registry", "control", "password", "reset", "sleep 2s", "wait", "uptime"}, "cycle": {"flag", "password", "registry", "control", "cold", "sleep 1ms", "registry", "control", "sleep 2s", "off", "sleep 2s", "on", "wait", "uptime"}}[op]
			if !reflect.DeepEqual(trace, want) {
				t.Fatalf("trace=%v want=%v", trace, want)
			}
		})
	}
}

func TestHostBMCPowerSelectionFailures(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"cold", "cycle", "reset", "get", "set", "offline", "online"} {
		for _, stage := range []string{"registry absent", "registry", "control"} {
			t.Run(op+"/"+stage, func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				var trace []string
				sentinel := errors.New("selection failed")
				m := bmcPowerModule(&mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					t.Error("command after selection failure")
					return nil, sentinel
				}})
				m.featureFlags = &bmcTraceFlags{poll: func(workflow.Context, string) error { trace = append(trace, "flag"); return nil }}
				m.bmcPasswordResetImpl = func(workflow.Context, *Module, *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
					trace = append(trace, "password")
					return nil, sentinel
				}
				m.nodeRegistry = &bmcTraceRegistry{get: func(workflow.Context, string) (*noderegistry.DatacenterNode, error) {
					trace = append(trace, "registry")
					if stage == "registry" {
						return nil, sentinel
					}
					return &noderegistry.DatacenterNode{Hostname: "node.example.test"}, nil
				}}
				if stage == "registry absent" {
					m.nodeRegistry = nil
				}
				m.getControlHostImpl = func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error) {
					trace = append(trace, "control")
					return nil, sentinel
				}
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					r, err := bmcRunOperation(ctx, m, bmcPowerConfig(), op)
					want := "failed to get control host: selection failed"
					if stage == "registry" {
						want = "failed to get node from noderegistry: selection failed"
						if op == "reset" {
							want = "failed to get node: selection failed"
						}
					}
					if stage == "registry absent" {
						want = "node registry is not set"
						if op == "cold" || op == "cycle" {
							want = "module does not have a nodeRegistry set"
						}
					}
					if err == nil || err.Error() != want || !reflect.ValueOf(r).IsNil() {
						t.Errorf("result=%v error=%v want=%q", r, err, want)
					}
					if stage != "registry absent" && !errors.Is(err, sentinel) {
						t.Error("cause lost")
					}
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				var want []string
				if op == "cycle" || op == "reset" {
					want = append(want, "flag")
				}
				if op == "cold" || op == "cycle" {
					want = append(want, "password")
				}
				if stage != "registry absent" {
					want = append(want, "registry")
				}
				if stage == "control" {
					want = append(want, "control")
				}
				if !reflect.DeepEqual(trace, want) {
					t.Errorf("trace=%v want=%v", trace, want)
				}
			})
		}
	}
}

func TestHostBMCPowerStatePolicy(t *testing.T) {
	// Keep serial: this test temporarily changes the exported process-wide policy.
	old := ValidPowerStates
	t.Cleanup(func() { ValidPowerStates = old })
	for _, tc := range []struct {
		state, after, command string
		custom, invalid       bool
	}{
		{state: "oN", command: "on"},
		{state: "OFF", command: "off"},
		{state: "ForceOff", command: "off"},
		{state: "GracefulShutdown", command: "soft"},
		{state: "ForceRestart", command: "reset"},
		{state: "Custom", command: "status", custom: true},
		{state: "On", after: "Custom", command: "status"},
		{state: "invalid", invalid: true},
	} {
		t.Run(tc.state+tc.after, func(t *testing.T) {
			ValidPowerStates = old
			if tc.custom {
				ValidPowerStates = []string{"custom"}
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			calls := 0
			e := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				calls++
				if a.Args[len(a.Args)-1] != tc.command {
					t.Errorf("mapping=%v", a.Args)
				}
				return &command.ExecuteCommandResult{}, nil
			}}
			m := bmcPowerModule(e)
			a := &SetPowerStateArgs{config: bmcPowerConfig(), nodeID: "node-1", State: tc.state}
			m.getControlHostImpl = func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error) {
				if tc.invalid {
					t.Error("selection before validation")
				}
				if tc.after != "" {
					a.State = tc.after
				}
				return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: "control-1"}}, nil
			}
			if tc.invalid {
				m.nodeRegistry = nil
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				r, err := setPowerStateImpl(ctx, m, a)
				if tc.invalid {
					want := fmt.Sprintf("invalid power state: invalid. Valid values are: %v", old)
					if err == nil || err.Error() != want || r != nil {
						t.Errorf("result=%v err=%v", r, err)
					}
				} else if err != nil || r == nil || !r.StateSet {
					t.Errorf("result=%v err=%v", r, err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			want := 1
			if tc.invalid {
				want = 0
			}
			if calls != want {
				t.Errorf("calls=%d want=%d", calls, want)
			}
		})
	}
}

func TestHostBMCPowerOnlineRetryTiming(t *testing.T) {
	t.Parallel()
	for _, recover := range []bool{false, true} {
		t.Run(fmt.Sprint(recover), func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			c := bmcPowerConfig()
			calls := 0
			var timers []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) {
				timers = append(timers, d)
				c.BmcNetwork = "changed.example.test"
				c.BmcRedfishUser = "changed"
			})
			m := bmcPowerModule(&mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				calls++
				network, user := "example.test", "operator"
				if calls > 1 {
					network, user = "changed.example.test", "changed"
				}
				if a.Args[2] != "'node.example.test."+network+"'" || a.Args[4] != user {
					t.Errorf("stale retry config=%v", a.Args)
				}
				if recover && calls == 3 {
					return &command.ExecuteCommandResult{}, nil
				}
				if calls%2 == 0 {
					return &command.ExecuteCommandResult{ExitCode: 1}, nil
				}
				return nil, errors.New("transient")
			}})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				r, err := verifyBmcOnlineImpl(ctx, m, &VerifyBmcOnlineArgs{config: c, nodeID: "node-1"})
				if err != nil || r == nil || r.Online != recover {
					t.Errorf("result=%v err=%v", r, err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			wantCalls, wantTimers := 30, 30
			if recover {
				wantCalls, wantTimers = 3, 2
			}
			if calls != wantCalls || len(timers) != wantTimers {
				t.Errorf("calls/timers=%d/%d want=%d/%d", calls, len(timers), wantCalls, wantTimers)
			}
			for _, d := range timers {
				if d != 10*time.Second {
					t.Error(d)
				}
			}
		})
	}
}

func TestHostBMCPowerFlagGate(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"cycle", "reset"} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/error=%v", op, fail), func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				var trace []string
				sentinel := errors.New("flag failed")
				m := bmcPowerModule(&mockCommandModule{executeCommandFunc: unexpectedCommand, waitForResponseFunc: unexpectedWaitForResponse})
				m.featureFlags = &bmcTraceFlags{poll: func(ctx workflow.Context, name string) error {
					trace = append(trace, "flag start")
					if fail {
						return sentinel
					}
					if err := workflow.Sleep(ctx, time.Second); err != nil {
						return err
					}
					trace = append(trace, "flag released")
					return nil
				}}
				m.nodeRegistry = &bmcTraceRegistry{get: func(workflow.Context, string) (*noderegistry.DatacenterNode, error) {
					trace = append(trace, "registry")
					return nil, errors.New("stop after flag")
				}}
				m.bmcPasswordResetImpl = func(workflow.Context, *Module, *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
					trace = append(trace, "password")
					return nil, nil
				}
				flagWaits := 0
				// Observe the actual flag wait; a startup-relative callback can
				// fire before the workflow begins on a busy test runner.
				env.SetOnTimerScheduledListener(func(_ string, delay time.Duration) {
					flagWaits++
					if delay != time.Second {
						t.Errorf("flag wait = %v, want %v", delay, time.Second)
					}
					if !reflect.DeepEqual(trace, []string{"flag start"}) {
						t.Errorf("work crossed blocked flag: %v", trace)
					}
				})
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					r, err := bmcRunOperation(ctx, m, bmcPowerConfig(), op)
					if !reflect.ValueOf(r).IsNil() {
						t.Errorf("result=%v", r)
					}
					if fail && (err == nil || err.Error() != "failed to check if no power ops flag is disabled: flag failed" || !errors.Is(err, sentinel)) {
						t.Errorf("flag error=%v", err)
					}
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				want := []string{"flag start"}
				wantWaits := 0
				if !fail {
					wantWaits = 1
					want = append(want, "flag released")
					if op == "cycle" {
						want = append(want, "password")
					}
					want = append(want, "registry")
				}
				if flagWaits != wantWaits {
					t.Errorf("flag waits = %d, want %d", flagWaits, wantWaits)
				}
				if !reflect.DeepEqual(trace, want) {
					t.Errorf("trace=%v want=%v", trace, want)
				}
			})
		}
	}
}

func TestHostBMCPowerLegacyFlagBypass(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"cycle", "reset"} {
		t.Run(op, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("power_ops_feature_flag", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			m := bmcPowerModule(&mockCommandModule{executeCommandFunc: unexpectedCommand, waitForResponseFunc: unexpectedWaitForResponse})
			m.featureFlags = &bmcTraceFlags{poll: func(workflow.Context, string) error { t.Error("legacy route called flag callback"); return nil }}
			m.nodeRegistry = nil
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := bmcRunOperation(ctx, m, bmcPowerConfig(), op)
				if err == nil {
					t.Error("expected missing registry")
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHostBMCPowerProbeSelectionCapture(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"get", "set", "offline", "online"} {
		t.Run(op, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			c := bmcPowerConfig()
			var trace []string
			node := &noderegistry.DatacenterNode{Hostname: "selected.example.test"}
			m := bmcPowerModule(&mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				trace = append(trace, "command")
				if a.NodeID != "changed-control" || a.Args[2] != "'selected.example.test.changed.example.test'" || a.Args[4] != "changed" {
					t.Errorf("configuration capture=%+v", a)
				}
				return &command.ExecuteCommandResult{}, nil
			}})
			m.nodeRegistry = &bmcTraceRegistry{get: func(workflow.Context, string) (*noderegistry.DatacenterNode, error) {
				trace = append(trace, "registry")
				c.BmcNetwork = "registry.example.test"
				return node, nil
			}}
			m.getControlHostImpl = func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error) {
				trace = append(trace, "control")
				c.BmcNetwork = "changed.example.test"
				c.BmcRedfishUser = "changed"
				node.Hostname = "mutated.example.test"
				return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: "changed-control"}}, nil
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error { _, err := bmcRunOperation(ctx, m, c, op); return err })
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(trace, []string{"registry", "control", "command"}) {
				t.Error(trace)
			}
		})
	}
}
