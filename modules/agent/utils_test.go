// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestCreateParamBuiltin(t *testing.T) {
	rt := scriptrt.NewRuntime(nil)

	tests := []struct {
		name        string
		toolParams  map[string]map[string]any
		callModule  string
		callKey     string
		want        any
		wantErr     bool
		errContains string
	}{
		{
			name: "get string value",
			toolParams: map[string]map[string]any{
				"test_module": {
					"key1": "value1",
				},
			},
			callModule: "test_module",
			callKey:    "key1",
			want:       "value1",
		},
		{
			name: "get int value",
			toolParams: map[string]map[string]any{
				"test_module": {
					"number": 42,
				},
			},
			callModule: "test_module",
			callKey:    "number",
			want:       int64(42),
		},
		{
			name: "unknown module",
			toolParams: map[string]map[string]any{
				"known": {
					"key": "value",
				},
			},
			callModule:  "unknown",
			callKey:     "key",
			wantErr:     true,
			errContains: "unknown module",
		},
		{
			name: "missing key",
			toolParams: map[string]map[string]any{
				"test_module": {
					"existing": "value",
				},
			},
			callModule:  "test_module",
			callKey:     "missing",
			wantErr:     true,
			errContains: "missing in module",
		},
		{
			name:        "empty toolParams",
			toolParams:  map[string]map[string]any{},
			callModule:  "any",
			callKey:     "key",
			wantErr:     true,
			errContains: "unknown module",
		},
		{
			name: "get bool value",
			toolParams: map[string]map[string]any{
				"test_module": {
					"flag": true,
				},
			},
			callModule: "test_module",
			callKey:    "flag",
			want:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			paramBuiltin := createParamBuiltin(rt, tt.toolParams)

			thread := &starlark.Thread{}
			args := starlark.Tuple{
				starlark.String(tt.callModule),
				starlark.String(tt.callKey),
			}

			result, err := paramBuiltin.CallInternal(thread, args, nil)

			if (err != nil) != tt.wantErr {
				t.Errorf("param() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if tt.wantErr {
				if !strings.Contains(err.Error(), tt.errContains) {
					t.Errorf("param() error = %v, want error containing %q", err, tt.errContains)
				}
				return
			}

			switch want := tt.want.(type) {
			case string:
				got, ok := result.(starlark.String)
				if !ok {
					t.Errorf("param() returned %T, want starlark.String", result)
					return
				}
				if string(got) != want {
					t.Errorf("param() = %v, want %v", string(got), want)
				}
			case int64:
				got, ok := result.(starlark.Int)
				if !ok {
					t.Errorf("param() returned %T, want starlark.Int", result)
					return
				}
				gotInt, _ := got.Int64()
				if gotInt != want {
					t.Errorf("param() = %v, want %v", gotInt, want)
				}
			case bool:
				got, ok := result.(starlark.Bool)
				if !ok {
					t.Errorf("param() returned %T, want starlark.Bool", result)
					return
				}
				if bool(got) != want {
					t.Errorf("param() = %v, want %v", bool(got), want)
				}
			}
		})
	}
}

func TestCreateParamBuiltin_InvalidArgs(t *testing.T) {
	rt := scriptrt.NewRuntime(nil)
	paramBuiltin := createParamBuiltin(rt, map[string]map[string]any{
		"test": {"key": "value"},
	})

	thread := &starlark.Thread{}

	tests := []struct {
		name        string
		args        starlark.Tuple
		wantErr     bool
		errContains string
	}{
		{
			name:        "no arguments",
			args:        starlark.Tuple{},
			wantErr:     true,
			errContains: "missing argument",
		},
		{
			name: "one argument only",
			args: starlark.Tuple{
				starlark.String("module"),
			},
			wantErr:     true,
			errContains: "missing argument",
		},
		{
			name: "wrong argument types",
			args: starlark.Tuple{
				starlark.MakeInt(42),
				starlark.String("key"),
			},
			wantErr:     true,
			errContains: "got int",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := paramBuiltin.CallInternal(thread, tt.args, nil)

			if (err != nil) != tt.wantErr {
				t.Errorf("param() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if tt.wantErr && !strings.Contains(err.Error(), tt.errContains) {
				t.Errorf("param() error = %v, want error containing %q", err, tt.errContains)
			}
		})
	}
}

func TestWrapIntoDurableValues(t *testing.T) {
	input := map[string]map[string]any{
		"module1": {
			"string_val": "hello",
			"int_val":    42,
			"bool_val":   true,
		},
		"module2": {
			"nested": map[string]any{
				"key": "value",
			},
		},
	}

	result := wrapIntoDurableValues(input)

	if len(result) != 2 {
		t.Errorf("wrapIntoDurableValues() len = %v, want 2", len(result))
	}

	if _, ok := result["module1"]; !ok {
		t.Error("wrapIntoDurableValues() missing module1")
	}

	if len(result["module1"]) != 3 {
		t.Errorf("wrapIntoDurableValues() module1 len = %v, want 3", len(result["module1"]))
	}

	stringVal := result["module1"]["string_val"]
	if stringVal == nil {
		t.Error("wrapIntoDurableValues() string_val is nil")
	} else if stringVal.Value != "hello" {
		t.Errorf("wrapIntoDurableValues() string_val = %v, want hello", stringVal.Value)
	}
}

func TestBuildRegisteredTool_Validation(t *testing.T) {
	tests := []struct {
		name        string
		toolDef     ToolDefinition
		wantErr     bool
		errContains string
	}{
		{
			name: "valid function with docstring",
			toolDef: ToolDefinition{
				Name: "valid_tool",
				Source: `def valid_tool():
	"""This is a valid tool"""
	return True`,
				ApprovalRequired: false,
			},
			wantErr: false,
		},
		{
			name: "function with parameters should fail",
			toolDef: ToolDefinition{
				Name: "invalid_with_params",
				Source: `def invalid_with_params(x, y):
	"""Tool with params"""
	return x + y`,
				ApprovalRequired: false,
			},
			wantErr:     true,
			errContains: "must be arg-free",
		},
		{
			name: "function without docstring should fail",
			toolDef: ToolDefinition{
				Name: "no_docstring",
				Source: `def no_docstring():
	return True`,
				ApprovalRequired: false,
			},
			wantErr:     true,
			errContains: "must start with a string literal docstring",
		},
		{
			name: "valid function with param calls",
			toolDef: ToolDefinition{
				Name: "tool_with_params",
				Source: `def tool_with_params():
	"""Tool that uses params"""
	cfg = param("module", "key")
	return cfg`,
				ApprovalRequired: false,
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tool, err := BuildRegisteredTool(tt.toolDef)

			if (err != nil) != tt.wantErr {
				t.Errorf("BuildRegisteredTool() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if tt.wantErr {
				if !strings.Contains(err.Error(), tt.errContains) {
					t.Errorf("BuildRegisteredTool() error = %v, want error containing %q", err, tt.errContains)
				}
				return
			}

			if tool == nil {
				t.Error("BuildRegisteredTool() returned nil tool")
				return
			}

			if tool.Name != tt.toolDef.Name {
				t.Errorf("BuildRegisteredTool() name = %v, want %v", tool.Name, tt.toolDef.Name)
			}

			if tool.ApprovalRequired != tt.toolDef.ApprovalRequired {
				t.Errorf("BuildRegisteredTool() approval_required = %v, want %v", tool.ApprovalRequired, tt.toolDef.ApprovalRequired)
			}
		})
	}
}

func TestDiagnosticToolDefinitionsRejectMalformedPolicy(t *testing.T) {
	for _, entry := range []map[string]any{
		{"tool": "status", "read_only": "true"},
		{"tool": "status", "read_only": true, "approval_required": "true"},
	} {
		if _, err := diagnosticToolDefinitions([]interface{}{entry}); err == nil {
			t.Errorf("accepted malformed policy: %v", entry)
		}
	}
}

func TestRemediationGrantIsScopedToOneWorkflowAttempt(t *testing.T) {
	const call = `sample.update("item", -1)`
	args := AgentWorkflowArgs{Tools: []RegisteredTool{{Name: "update", ToolType: ToolTypeExpression, Source: call}}, RemediationGrant: map[string]string{"update": call}}
	for _, first := range []bool{true, false} {
		p, err := newRemediationPolicy(args, first)
		if err != nil {
			t.Fatal(err)
		}
		if (p.grant != "") != first {
			t.Fatalf("first attempt=%t, grant=%q", first, p.grant)
		}
	}
	args.RemediationGrant["second"] = call
	if _, err := newRemediationPolicy(args, true); err == nil {
		t.Fatal("accepted multiple grants")
	}
}

func TestRemediationPolicyRequiresIndependentPreflight(t *testing.T) {
	for _, guard := range []RegisteredTool{
		{Name: "guard", ToolType: ToolTypeFunction},
		{Name: "guard", ToolType: ToolTypeFunction, ReadOnly: true, ApprovalRequired: true},
		{Name: "guard", ToolType: ToolTypeFunction, ReadOnly: true, Precondition: "guard"},
	} {
		args := AgentWorkflowArgs{Tools: []RegisteredTool{guard, {Name: "action", Precondition: "guard"}}}
		if _, err := newRemediationPolicy(args, true); err == nil {
			t.Fatalf("accepted invalid precondition: %+v", guard)
		}
	}
}
