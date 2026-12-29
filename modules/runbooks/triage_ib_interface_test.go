// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func TestParseDownIBInterfaces(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, []string]{
		{
			name: "returns only down InfiniBand interfaces",
			input: strings.Join([]string{
				"mlx5_0 port 1 ==> ibp26s0 (Up)",
				"mlx5_1 port 1 ==> ibp27s0 (Down)",
				"mlx5_2 port 1 ==> enp64s0 (Down)",
				"mlx5_3 port 1 ==> ibp65s0 (Down)",
			}, "\n"),
			want: []string{"ibp27s0", "ibp65s0"},
		},
		{
			name: "deduplicates down interfaces by first occurrence",
			input: strings.Join([]string{
				"mlx5_1 port 1 ==> ibp27s0 (Down)",
				"mlx5_1 port 1 ==> ibp27s0 (Down)",
				"mlx5_3 port 1 ==> ibp65s0 (Down)",
			}, "\n"),
			want: []string{"ibp27s0", "ibp65s0"},
		},
		{name: "rejects an unsafe down interface", input: "mlx5_0 port 1 ==> ibp0;reboot (Down)", wantErr: true},
		{name: "rejects nonempty malformed output", input: "unexpected status text", wantErr: true},
	}
	runParserTests(t, tests, parseDownIBInterfaces)
}

func TestIBNetworkDeviceDiscoveryFollowsSysfsSymlinks(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name             string
		withInterface    bool
		withoutNet       bool
		missingRoot      bool
		permissionDenied bool
		brokenLink       bool
	}{
		{name: "follows sysfs links without following backlinks", withInterface: true},
		{name: "skips adapters without net directories", withInterface: true, withoutNet: true},
		{name: "no adapters"},
		{name: "only adapters without net directories", withoutNet: true},
		{name: "missing root remains an error", missingRoot: true},
		{name: "permission error with a readable adapter", withInterface: true, withoutNet: true, permissionDenied: true},
		{name: "lookup error with a readable adapter", withInterface: true, withoutNet: true, brokenLink: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.permissionDenied && os.Geteuid() == 0 {
				t.Skip("root bypasses directory permissions")
			}
			base := t.TempDir()
			root := filepath.Join(base, "class with 'quotes'", "infiniband")
			if !tt.missingRoot {
				if err := os.MkdirAll(root, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			var want string
			for _, adapter := range []struct {
				name string
				add  bool
				net  bool
			}{
				{name: "mlx5_0", add: tt.withoutNet},
				{name: "mlx5_1", add: tt.withInterface, net: true},
			} {
				if !adapter.add {
					continue
				}
				pci := filepath.Join(base, "devices", adapter.name)
				hca := filepath.Join(pci, "infiniband", adapter.name)
				if err := os.MkdirAll(hca, 0o755); err != nil {
					t.Fatal(err)
				}
				links := map[string]string{
					filepath.Join(root, adapter.name): hca,
					filepath.Join(hca, "device"):      pci,
				}
				if adapter.net {
					iface := filepath.Join(pci, "net", "ibp27s0")
					if err := os.MkdirAll(iface, 0o755); err != nil {
						t.Fatal(err)
					}
					links[filepath.Join(iface, "device")] = pci
					want = filepath.Join(root, adapter.name, "device", "net", "ibp27s0")
				}
				if adapter.name == "mlx5_0" && tt.brokenLink {
					links[filepath.Join(hca, "device")] = filepath.Join(pci, "missing")
				}
				for link, target := range links {
					if err := os.Symlink(target, link); err != nil {
						t.Fatal(err)
					}
				}
				if adapter.name == "mlx5_0" && tt.permissionDenied {
					t.Cleanup(func() {
						if err := os.Chmod(pci, 0o755); err != nil {
							t.Error(err)
						}
					})
					if err := os.Chmod(pci, 0); err != nil {
						t.Fatal(err)
					}
				}
			}

			command := exec.Command("sh", "-c", "find "+strings.Join(ibNetworkDeviceDiscoveryArgs(root), " "))
			output, err := command.CombinedOutput()
			if tt.missingRoot || tt.permissionDenied || tt.brokenLink {
				if err == nil {
					t.Fatalf("discovery succeeded despite a lookup error: %s", output)
				}
				return
			}
			if err != nil {
				t.Fatalf("discovery failed: %v: %s", err, output)
			}
			if got := strings.TrimSpace(string(output)); got != want {
				t.Fatalf("discovered paths = %q, want %q", got, want)
			}
		})
	}
}

func TestParseIBNetworkDevices(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, []ibNetworkDevice]{
		{
			name: "parses network device paths",
			input: strings.Join([]string{
				"/sys/class/infiniband/mlx5_0/device/net/ibp26s0",
				"/sys/class/infiniband/mlx5_0/device/net/ibp26s0",
				"/sys/class/infiniband/mlx5_1/device/net/ibp27s0",
			}, "\n"),
			want: []ibNetworkDevice{
				{deviceName: "mlx5_0", interfaceName: "ibp26s0", sysfsPath: "/sys/class/infiniband/mlx5_0/device/net/ibp26s0"},
				{deviceName: "mlx5_1", interfaceName: "ibp27s0", sysfsPath: "/sys/class/infiniband/mlx5_1/device/net/ibp27s0"},
			},
		},
		{
			name:  "ignores non InfiniBand network device paths",
			input: "/sys/class/infiniband/mlx5_4/device/net/enp90s0f0np0",
			want:  []ibNetworkDevice{},
		},
		{name: "rejects empty output", wantErr: true},
		{name: "rejects wrong sysfs root", input: "/tmp/mlx5_0/device/net/ibp26s0", wantErr: true},
		{name: "rejects unsafe device name", input: "/sys/class/infiniband/mlx5_0;id/device/net/ibp26s0", wantErr: true},
		{name: "rejects unsafe interface name", input: "/sys/class/infiniband/mlx5_0/device/net/ibp26s0;id", wantErr: true},
	}
	runParserTests(t, tests, parseIBNetworkDevices)
}

func TestParsePCIAddress(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, string]{
		{name: "parses domain PCI address", input: "0000:65:00.0", want: "0000:65:00.0"},
		{name: "parses PCI address without domain", input: "65:00.0", want: "65:00.0"},
		{name: "rejects empty output", wantErr: true},
		{name: "rejects extra text", input: "0000:65:00.0 unexpected", wantErr: true},
		{name: "rejects shell metacharacters", input: "0000:65:00.0;id", wantErr: true},
		{name: "rejects multiline output", input: "0000:64:00.0\n0000:65:00.0", wantErr: true},
	}
	runParserTests(t, tests, parsePCIAddress)
}

func TestParseLinkDownEventCount(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, int]{
		{name: "parses zero", input: "link_down_events_phy: 0", want: 0},
		{name: "parses nonzero count", input: "link_down_events_phy: 2", want: 2},
		{name: "rejects missing key", input: "other_counter: 2", wantErr: true},
		{name: "rejects negative count", input: "link_down_events_phy: -1", wantErr: true},
		{name: "rejects nonnumeric count", input: "link_down_events_phy: many", wantErr: true},
		{name: "rejects duplicate key", input: "link_down_events_phy: 1\nlink_down_events_phy: 2", wantErr: true},
	}
	runParserTests(t, tests, parseLinkDownEventCount)
}

func TestParseIBDeviceNames(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, []string]{
		{name: "parses device names", input: "mlx5_0\nmlx5_12\nmlx5_0", want: []string{"mlx5_0", "mlx5_12"}},
		{name: "rejects empty output", wantErr: true},
		{name: "rejects shell metacharacters", input: "mlx5_0;id", wantErr: true},
		{name: "rejects non mlx name", input: "irdma0", wantErr: true},
	}
	runParserTests(t, tests, parseIBDeviceNames)
}

func TestParseIBLinkLayer(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, bool]{
		{name: "recognizes InfiniBand", input: "InfiniBand", want: true},
		{name: "recognizes Ethernet", input: "Ethernet", want: false},
		{name: "rejects empty output", wantErr: true},
		{name: "rejects unknown link layer", input: "Unknown", wantErr: true},
	}
	runParserTests(t, tests, parseIBLinkLayer)
}

func TestParseIBLID(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, string]{
		{name: "parses decimal LID", input: "17", want: "17"},
		{name: "parses hexadecimal LID", input: "0x0011", want: "0x0011"},
		{name: "rejects empty output", wantErr: true},
		{name: "rejects zero", input: "0", wantErr: true},
		{name: "rejects negative LID", input: "-1", wantErr: true},
		{name: "rejects shell metacharacters", input: "17;id", wantErr: true},
	}
	runParserTests(t, tests, parseIBLID)
}

func ibResponse(stdout string) *commandtest.MockCommandResponse {
	return &commandtest.MockCommandResponse{
		Result: &command.ExecuteCommandResult{Stdout: stdout},
	}
}

func executeTriageIbInterfaceDirect(
	t *testing.T,
	module *Module,
) (*TriageIbInterfaceResult, error) {
	t.Helper()
	if module.validateHostPresentImpl == nil {
		module.validateHostPresentImpl = func(
			workflow.Context,
			*Module,
			*validateHostPresentArgs,
		) (*validateHostPresentResult, error) {
			return &validateHostPresentResult{}, nil
		}
	}
	return executeTriageWorkflow(t,
		func(ctx workflow.Context) (*TriageIbInterfaceResult, error) {
			return triageIbInterface(ctx, module, &TriageIbInterfaceArgs{
				config: &ClusterConfig{},
				nodeID: "node-1",
			})
		},
	)
}

func directIBCommandMapping(nodeID string) map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse {
	return map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "ibdev2netdev")): {
			ibResponse("mlx5_1 port 1 ==> ibp27s0 (Down)"),
			ibResponse("mlx5_1 port 1 ==> ibp27s0 (Up)"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "ip", "link", "set", "ibp27s0", "up")): {
			ibResponse(""),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "find", ibNetworkDeviceDiscoveryArgs("/sys/class/infiniband")...)): {
			ibResponse("/sys/class/infiniband/mlx5_1/device/net/ibp27s0\n/sys/class/infiniband/mlx5_4/device/net/enp90s0f0np0"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "readlink", "-f", "/sys/class/infiniband/mlx5_1/device/net/ibp27s0/device")): {
			ibResponse("/sys/devices/pci0000:00/0000:65:00.0"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "ethtool", "-S", "ibp27s0")): {
			ibResponse("link_down_events_phy: 0"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "find", "/sys/class/infiniband", "-mindepth", "1", "-maxdepth", "1", "-name", "'mlx*'", "-printf", "'%f\n'")): {
			ibResponse("mlx5_1"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "cat", "/sys/class/infiniband/mlx5_1/ports/1/link_layer")): {
			ibResponse("InfiniBand"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "cat", "/sys/class/infiniband/mlx5_1/ports/1/lid")): {
			ibResponse("17"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "perfquery", "-R", "-a", "17")): {
			ibResponse(""),
		},
	}
}

func TestTriageIbInterfaceDirectSuccess(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	executor := commandtest.NewSequentialMockCommandExecutor(directIBCommandMapping(nodeID))
	module := &Module{ssh: executor}
	module.healthCheckImpl = func(
		workflow.Context,
		*Module,
		*HealthCheckArgs,
	) (*HealthCheckResult, error) {
		return &HealthCheckResult{Results: &ResultsReport{Result: "PASS"}}, nil
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || !result.Success {
		t.Fatalf("triageIbInterface() = %#v, want successful result", result)
	}
	if got, want := executor.GetExecuteCommandCallCount(), 10; got != want {
		t.Fatalf("ExecuteCommand() calls = %d, want %d", got, want)
	}
}

func TestTriageIbInterfaceDirectReturnsFalseWhenInterfaceStaysDown(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	executor := commandtest.NewSequentialMockCommandExecutor(map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "ibdev2netdev")): {
			ibResponse("mlx5_1 port 1 ==> ibp27s0 (Down)"),
			ibResponse("mlx5_1 port 1 ==> ibp27s0 (Down)"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "ip", "link", "set", "ibp27s0", "up")): {ibResponse("")},
	})
	healthCheckCalled := false
	module := &Module{
		ssh: executor,
		healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
			healthCheckCalled = true
			return nil, nil
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.Success {
		t.Fatalf("triageIbInterface() = %#v, want unsuccessful result", result)
	}
	if healthCheckCalled {
		t.Fatal("health check ran after an interface stayed down")
	}
	if got, want := executor.GetExecuteCommandCallCount(), 3; got != want {
		t.Fatalf("ExecuteCommand() calls = %d, want %d", got, want)
	}
}

func TestTriageIbInterfaceDirectReturnsFalseForMultipleNonzeroCounters(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	executor := commandtest.NewSequentialMockCommandExecutor(map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "ibdev2netdev")): {ibResponse("mlx5_1 port 1 ==> ibp27s0 (Up)")},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "find", ibNetworkDeviceDiscoveryArgs("/sys/class/infiniband")...)): {
			ibResponse("/sys/class/infiniband/mlx5_1/device/net/ibp27s0\n/sys/class/infiniband/mlx5_2/device/net/ibp28s0"),
		},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "readlink", "-f", "/sys/class/infiniband/mlx5_1/device/net/ibp27s0/device")): {ibResponse("/sys/devices/pci0000:00/0000:65:00.0")},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "ethtool", "-S", "ibp27s0")):                                         {ibResponse("link_down_events_phy: 1")},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "readlink", "-f", "/sys/class/infiniband/mlx5_2/device/net/ibp28s0/device")): {ibResponse("/sys/devices/pci0000:00/0000:66:00.0")},
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "ethtool", "-S", "ibp28s0")):                                         {ibResponse("link_down_events_phy: 2")},
	})
	healthCheckCalled := false
	module := &Module{
		ssh: executor,
		healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
			healthCheckCalled = true
			return nil, nil
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.Success {
		t.Fatalf("triageIbInterface() = %#v, want unsuccessful result", result)
	}
	if healthCheckCalled {
		t.Fatal("health check ran after multiple nonzero counters")
	}
	if got, want := executor.GetExecuteCommandCallCount(), 7; got != want {
		t.Fatalf("ExecuteCommand() calls = %d, want %d", got, want)
	}
}

func TestTriageIbInterfaceDirectReturnsFalseWhenHealthCheckDoesNotPass(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	module := &Module{
		ssh: commandtest.NewSequentialMockCommandExecutor(directIBCommandMapping(nodeID)),
		healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
			return &HealthCheckResult{Results: &ResultsReport{Result: "FAIL"}}, nil
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.Success {
		t.Fatalf("triageIbInterface() = %#v, want unsuccessful result", result)
	}
}

func TestTriageIbInterfaceDirectWrapsHealthCheckErrors(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	healthCheckErr := errors.New("node.example: health check command failed")
	module := &Module{
		ssh: commandtest.NewSequentialMockCommandExecutor(directIBCommandMapping(nodeID)),
		validateHostPresentImpl: func(
			workflow.Context,
			*Module,
			*validateHostPresentArgs,
		) (*validateHostPresentResult, error) {
			return &validateHostPresentResult{}, nil
		},
		healthCheckImpl: func(
			workflow.Context,
			*Module,
			*HealthCheckArgs,
		) (*HealthCheckResult, error) {
			return nil, healthCheckErr
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if result != nil {
		t.Fatalf("triageIbInterface() result = %#v, want nil", result)
	}
	assertTriageError(
		t,
		err,
		"run health check after InfiniBand triage: node.example: health check command failed",
		healthCheckErr,
	)
}

func TestTriageIbInterfaceDirectRequiresSSH(t *testing.T) {
	t.Parallel()

	result, err := executeTriageIbInterfaceDirect(t, &Module{})
	if result != nil {
		t.Fatalf("triageIbInterface() result = %#v, want nil", result)
	}
	if err == nil || err.Error() != "SSH module is required for InfiniBand triage" {
		t.Fatalf("triageIbInterface() error = %v, want SSH requirement error", err)
	}
}

func TestTriageIbInterfaceDirectValidatesHostBeforeSSH(t *testing.T) {
	t.Parallel()

	validationErr := errors.New("node.example: validation failed")
	validationCalled := false
	executor := commandtest.NewSequentialMockCommandExecutor(nil)
	module := &Module{
		ssh: executor,
		validateHostPresentImpl: func(
			_ workflow.Context,
			_ *Module,
			args *validateHostPresentArgs,
		) (*validateHostPresentResult, error) {
			validationCalled = true
			if args.config == nil || args.nodeID != NodeID("node-1") {
				t.Fatalf("validateHostPresentImpl() args = %#v, want node-1 with config", args)
			}
			return nil, validationErr
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if result != nil {
		t.Fatalf("triageIbInterface() result = %#v, want nil", result)
	}
	if !validationCalled {
		t.Fatal("triageIbInterface() did not validate the host")
	}
	if got := executor.GetExecuteCommandCallCount(); got != 0 {
		t.Fatalf("ExecuteCommand() calls = %d, want 0 after validation failure", got)
	}
	assertTriageError(
		t,
		err,
		"validate host before InfiniBand triage: node.example: validation failed",
		validationErr,
	)
}

func TestTriageIbInterfaceDirectTreatsRecoveryAsBestEffort(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	mapping := directIBCommandMapping(nodeID)
	mapping[commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "ip", "link", "set", "ibp27s0", "up"))] = []*commandtest.MockCommandResponse{{Error: fmt.Errorf("recovery unavailable")}}
	module := &Module{
		ssh: commandtest.NewSequentialMockCommandExecutor(mapping),
		healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
			return &HealthCheckResult{Results: &ResultsReport{Result: "PASS"}}, nil
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || !result.Success {
		t.Fatalf("triageIbInterface() = %#v, want successful result", result)
	}
}

func TestTriageIbInterfaceDirectRequiresCounterReset(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	mapping := directIBCommandMapping(nodeID)
	mapping[commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "sudo", "perfquery", "-R", "-a", "17"))] = []*commandtest.MockCommandResponse{{
		Result: &command.ExecuteCommandResult{
			ExitCode: 9,
			Stdout:   "counter reset started",
			Stderr:   "perfquery reset failed",
		},
	}}
	module := &Module{
		ssh: commandtest.NewSequentialMockCommandExecutor(mapping),
		healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
			t.Fatal("health check ran after counter reset failure")
			return nil, nil
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if result != nil {
		t.Fatalf("triageIbInterface() result = %#v, want nil", result)
	}
	assertTriageError(
		t,
		err,
		"reset InfiniBand link-down counters: command exited with code 9, stdout: counter reset started, stderr: perfquery reset failed",
		nil,
	)
}

func TestTriageIbInterfaceDirectReturnsParseErrors(t *testing.T) {
	t.Parallel()

	const nodeID = "node-1"
	executor := commandtest.NewSequentialMockCommandExecutor(map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(directTriageCommand(nodeID, "ibdev2netdev")): {ibResponse("malformed interface output")},
	})
	healthCheckCalled := false
	module := &Module{
		ssh: executor,
		healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
			healthCheckCalled = true
			return nil, nil
		},
	}

	result, err := executeTriageIbInterfaceDirect(t, module)
	if result != nil {
		t.Fatalf("triageIbInterface() result = %#v, want nil", result)
	}
	if err == nil || !strings.Contains(err.Error(), "parse InfiniBand interface status") {
		t.Fatalf("triageIbInterface() error = %v, want parse error", err)
	}
	if healthCheckCalled {
		t.Fatal("health check ran after a parser error")
	}
	if got, want := executor.GetExecuteCommandCallCount(), 1; got != want {
		t.Fatalf("ExecuteCommand() calls = %d, want %d", got, want)
	}
}
