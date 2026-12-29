// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// ModuleConfig enables the module. Connection settings stay with the worker
// deployment so tenant editors cannot redirect credentials.
type ModuleConfig struct{}

func (ModuleConfig) Validate() error { return nil }

func init() {
	modules.RegisterConstruct(ModuleName, func(_ *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return newModule(w, func(ctx context.Context) (*client, error) {
			return configuredClients.resolve(ctx, infra.TenantWorkflowExecutor)
		}), nil
	})
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			var config ModuleConfig
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&config); err != nil {
				return nil, err
			}
			return &config, nil
		},
	})
}
