// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/hostinventory"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type fakeInventoryModule struct {
	onHostSummaries func()
}

func (*fakeInventoryModule) Doc() string { return "" }

func (*fakeInventoryModule) ToStarDict(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
	return nil
}

func (f *fakeInventoryModule) HostSummaries(context.Context) ([]hostinventory.HostSummary, error) {
	if f.onHostSummaries != nil {
		f.onHostSummaries()
	}
	return nil, nil
}

func TestLoadHostInventoryProvider(t *testing.T) {
	leaf := func(name string, mod scriptrt.Module) modules.ModuleSpec {
		return modules.ModuleSpec{Name: name, Load: func(*modules.Loader) (modules.ModuleFeatures, error) {
			return modules.ModuleFeatures{Name: name, Module: mod}, nil
		}}
	}
	inventory := &fakeInventoryModule{}
	other := scriptrt.ModuleFunc("a module that serves no host inventory", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
		return nil
	})
	notConfigured := modules.ModuleSpec{Name: "unset-inventory", Load: func(*modules.Loader) (modules.ModuleFeatures, error) {
		return modules.ModuleFeatures{}, modules.ErrDependencyNotConfigured
	}}
	broken := modules.ModuleSpec{Name: "broken-inventory", Load: func(*modules.Loader) (modules.ModuleFeatures, error) {
		return modules.ModuleFeatures{}, errors.New("dial failed")
	}}
	tests := map[string]struct {
		specs   []modules.ModuleSpec
		names   []string
		want    hostinventory.Provider
		wantErr string
	}{
		"no provider registered":                 {specs: []modules.ModuleSpec{leaf("inventory", inventory)}},
		"registered provider not in this loader": {names: []string{"inventory"}},
		"registered provider not configured":     {specs: []modules.ModuleSpec{notConfigured}, names: []string{"unset-inventory"}},
		"one provider": {
			specs: []modules.ModuleSpec{leaf("inventory", inventory), notConfigured},
			names: []string{"inventory", "unset-inventory"},
			want:  inventory,
		},
		"two providers": {
			specs:   []modules.ModuleSpec{leaf("a-inventory", inventory), leaf("b-inventory", inventory)},
			names:   []string{"a-inventory", "b-inventory"},
			wantErr: "modules a-inventory, b-inventory all implement hostinventory.Provider",
		},
		"configured provider that fails to load": {
			specs:   []modules.ModuleSpec{broken},
			names:   []string{"broken-inventory"},
			wantErr: "dial failed",
		},
		"registered module that is not a provider": {
			specs:   []modules.ModuleSpec{leaf("other", other)},
			names:   []string{"other"},
			wantErr: `module "other" is registered as a host inventory provider`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := loadHostInventoryProvider(modules.NewLoader(tc.specs...), tc.names)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("loadHostInventoryProvider() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("loadHostInventoryProvider() = %v, want %v", got, tc.want)
			}
		})
	}
}
