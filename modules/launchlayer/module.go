// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// ModuleName keeps tenant registration and Temporal activity names aligned.
const ModuleName = "launchlayer"

type module struct {
	getInstance     temporalutil.ExecuteActivityFunc[instanceArgs, Instance]
	resolveInstance temporalutil.ExecuteActivityFunc[resolveInstanceArgs, Instance]
	submitOperation temporalutil.ExecuteActivityFunc[submitArgs, Operation]
	getOperation    temporalutil.ExecuteActivityFunc[operationArgs, Operation]
}

func newModule(w worker.Worker, resolve resolveClient) *module {
	// A cold activity needs time for both the SSA exchange and the Compute request.
	timeouts := temporalutil.DefaultFastTimeout
	timeouts.StartToClose = 2*httpRequestTimeout + 5*time.Second
	// Compute deduplicates the same operation ID and body, so retrying after an
	// uncertain response is safe.
	return &module{
		getInstance:     temporalutil.RegisterActivity(w, ModuleName, "get_instance", withClient(resolve, (*client).getInstance), timeouts),
		resolveInstance: temporalutil.RegisterActivity(w, ModuleName, "resolve_instance", withClient(resolve, (*client).resolveInstance), timeouts),
		submitOperation: temporalutil.RegisterActivity(w, ModuleName, "submit_operation", withClient(resolve, (*client).submitOperation), timeouts),
		getOperation:    temporalutil.RegisterActivity(w, ModuleName, "get_operation", withClient(resolve, (*client).getOperation), timeouts),
	}
}

func (m *module) waitForOperation(ctx workflow.Context, args operationArgs, timeout time.Duration) (*Operation, error) {
	if timeout <= 0 {
		return nil, errors.New("timeout must be a positive duration")
	}
	const interval = 15 * time.Second
	deadline := workflow.Now(ctx).Add(timeout)
	for remaining := deadline.Sub(workflow.Now(ctx)); remaining > 0; remaining = deadline.Sub(workflow.Now(ctx)) {
		// Bound each read and its activity retries by the remaining workflow wait budget.
		result, err := m.getOperation(ctx, args, temporalutil.WithActivityScheduleToCloseTimeout(remaining)).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("read LaunchLayer operation %q while waiting: %w", args.OperationID, err)
		}
		switch result.Status {
		case "SUCCEEDED", "FAILED", "NEEDS_ATTENTION":
			return result, nil
		case "QUEUED", "RUNNING":
		default:
			return nil, fmt.Errorf("LaunchLayer operation %q returned unexpected status %q", args.OperationID, result.Status)
		}
		if err := workflow.Sleep(ctx, min(interval, deadline.Sub(workflow.Now(ctx)))); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("timed out waiting for LaunchLayer operation %q", args.OperationID)
}

func (*module) Doc() string {
	return "Inspect LaunchLayer instances and submit or track Compute API lifecycle operations."
}

func (*module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A LaunchLayer compute instance.", &Instance{}),
		scriptrt.MakeStarType("A provider observation of instance health.", &InstanceHealth{}),
		scriptrt.MakeStarType("An asynchronous LaunchLayer lifecycle operation.", &Operation{}),
	}
}

func (m *module) ToStarDict(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
	instanceID := scriptrt.Param{Name: "instance_id", Doc: "LaunchLayer Compute instance ID."}
	operationID := scriptrt.Param{Name: "operation_id", Doc: "Caller-chosen operation ID. Use a new ID for each new operation. Retry a submission with the same instance ID, operation ID, action, and reason."}
	operation := []scriptrt.Return{{Name: "operation", Doc: "Current lifecycle operation state."}}

	return scriptrt.StarDict{
		"get_instance": scriptrt.MakeStarFn(
			"Read a LaunchLayer instance and its last health observation.",
			[]scriptrt.Param{instanceID},
			[]scriptrt.Return{{Name: "instance", Doc: "Compute instance and health."}},
			func(ctx workflow.Context, id string) (*Instance, error) {
				return m.getInstance(ctx, instanceArgs{InstanceID: id}).Get(ctx)
			},
		),
		"resolve_instance": scriptrt.MakeStarFn(
			"Resolve a non-terminated Compute instance in the configured organization by its bare-metal hardware identity.",
			[]scriptrt.Param{
				{Name: "serial", Doc: "Chassis serial. Supply exactly one hardware identifier.", Optional: true, Default: ""},
				{Name: "machine_id", Doc: "NICo machine ID. Supply exactly one hardware identifier.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "instance", Doc: "The uniquely matched Compute instance."}},
			func(ctx workflow.Context, serial, machineID string) (*Instance, error) {
				return m.resolveInstance(ctx, resolveInstanceArgs{Serial: serial, MachineID: machineID}).Get(ctx)
			},
		),
		"submit_operation": scriptrt.MakeStarFn(
			"Submit a lifecycle action. Acceptance starts an asynchronous operation. Use get_operation to check its outcome.",
			[]scriptrt.Param{
				instanceID,
				operationID,
				{Name: "action", Doc: "RESTART or POWER_CYCLE. VMs support RESTART only."},
				{Name: "reason", Doc: "Required for POWER_CYCLE.", Optional: true, Default: ""},
			},
			operation,
			func(ctx workflow.Context, id, key, action, reason string) (*Operation, error) {
				return m.submitOperation(ctx, submitArgs{
					Operation: operationArgs{InstanceID: id, OperationID: key},
					Request:   operationRequest{Action: action, Reason: reason},
				}).Get(ctx)
			},
		),
		"get_operation": scriptrt.MakeStarFn(
			"Read an operation by its retry key. NEEDS_ATTENTION means the provider outcome is unknown.",
			[]scriptrt.Param{instanceID, operationID},
			operation,
			func(ctx workflow.Context, id, key string) (*Operation, error) {
				return m.getOperation(ctx, operationArgs{InstanceID: id, OperationID: key}).Get(ctx)
			},
		),
		"wait_for_operation": scriptrt.MakeStarFn(
			"Poll an existing operation until SUCCEEDED, FAILED, or NEEDS_ATTENTION. Inspect the returned status before proceeding.",
			[]scriptrt.Param{
				instanceID,
				operationID,
				{Name: "timeout", Doc: "Total wait budget, including status read retries.", Optional: true, Default: "35m"},
			},
			operation,
			func(ctx workflow.Context, id, key, timeout string) (*Operation, error) {
				duration, err := time.ParseDuration(timeout)
				if err != nil {
					return nil, fmt.Errorf("parse LaunchLayer operation timeout: %w", err)
				}
				return m.waitForOperation(ctx, operationArgs{InstanceID: id, OperationID: key}, duration)
			},
		),
	}
}
