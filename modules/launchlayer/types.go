// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import "github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"

// Instance carries the identifiers and health needed to match a workflow node to its Compute instance.
type Instance struct {
	InstanceID   string          `json:"instance_id"`
	InstanceType string          `json:"instance_type"`
	MachineID    string          `json:"machine_id"`
	Serial       string          `json:"serial"`
	Status       string          `json:"status"`
	Health       *InstanceHealth `json:"health"`
	HealthStale  bool            `json:"health_stale"`
}

func (i *Instance) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"instance_id":   scriptrt.MakeStarValue("Compute instance ID.", i.InstanceID),
		"instance_type": scriptrt.MakeStarValue("Settings catalog name for the instance type.", i.InstanceType),
		"machine_id":    scriptrt.MakeStarValue("NICo machine ID when available.", i.MachineID),
		"serial":        scriptrt.MakeStarValue("Chassis serial when available.", i.Serial),
		"status":        scriptrt.MakeStarValue("Compute instance status.", i.Status),
		"health":        scriptrt.MakeStarValue("Last provider health observation, or None.", i.Health),
		"health_stale":  scriptrt.MakeStarValue("Whether the provider health is stale or absent.", i.HealthStale || i.Health == nil),
	}
}

// InstanceHealth keeps the provider observation distinct from the instance lifecycle status.
type InstanceHealth struct {
	State         string `json:"state"`
	ReasonCode    string `json:"reason_code"`
	ProviderState string `json:"provider_state"`
	ObservedAt    string `json:"observed_at"`
}

// Attrs makes the observation timestamp available for workflow decisions about freshness.
func (h *InstanceHealth) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"state":          scriptrt.MakeStarValue("Observed provider health state.", h.State),
		"reason_code":    scriptrt.MakeStarValue("Machine-readable cause of the health state.", h.ReasonCode),
		"provider_state": scriptrt.MakeStarValue("Underlying provider state, such as Ready or Provisioning, when available.", h.ProviderState),
		"observed_at":    scriptrt.MakeStarValue("Timestamp of the last successful provider observation.", h.ObservedAt),
	}
}

// Operation captures the provider's asynchronous result so callers can distinguish acceptance from completion.
type Operation struct {
	InstanceID  string `json:"instance_id"`
	OperationID string `json:"operation_id"`
	Action      string `json:"action"`
	Status      string `json:"status"`
	Stage       string `json:"stage"`
	ErrorCode   string `json:"error_code"`
	Retryable   *bool  `json:"retryable,omitempty"`
}

// Attrs gives Starlark workflows the provider state and error code for handling terminal outcomes.
func (o *Operation) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"instance_id":  scriptrt.MakeStarValue("Compute instance ID.", o.InstanceID),
		"operation_id": scriptrt.MakeStarValue("Caller-chosen retry key.", o.OperationID),
		"action":       scriptrt.MakeStarValue("Requested lifecycle action.", o.Action),
		"status":       scriptrt.MakeStarValue("QUEUED, RUNNING, SUCCEEDED, FAILED, or NEEDS_ATTENTION.", o.Status),
		"stage":        scriptrt.MakeStarValue("Informational provider execution stage.", o.Stage),
		"error_code":   scriptrt.MakeStarValue("Machine-readable error code when present.", o.ErrorCode),
		"retryable":    scriptrt.MakeStarValue("Provider retry hint, or None when omitted.", o.Retryable),
	}
}
