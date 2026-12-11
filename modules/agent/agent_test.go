// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type customParam struct {
	ID   string
	Code int
}

func TestNewModuleRequiresTenantWorkflowExecutor(t *testing.T) {
	_, err := NewModule(ModuleConfig{}, nil, nil, nil, nil, nil, nil, nil, "", nil, "")
	if err == nil || err.Error() != "tenant workflow executor is required" {
		t.Fatalf("NewModule() error = %v, want tenant workflow executor is required", err)
	}
}

func TestToolsPassedThroughWorkflowArgs(t *testing.T) {
	scriptrt.RegisterDurableValueType[customParam]()

	// Test that RegisteredTool structs can be passed through workflow arguments
	// This ensures tools are available on any worker

	tool1 := RegisteredTool{
		Name:             "test_func_tool",
		Docstring:        "Test function tool",
		ApprovalRequired: false,
		Source:           "def test_func_tool():\n    return 'test'",
		SourceHash:       "hash1",
		RequiredParams:   map[string][]string{},
		ToolType:         ToolTypeFunction,
	}

	tool2 := RegisteredTool{
		Name:             "reset_node",
		Docstring:        "Reset a node",
		ApprovalRequired: true,
		Source:           "gcp.reset(param('gcp', 'node_id'))",
		SourceHash:       "hash2",
		RequiredParams:   map[string][]string{"gcp": {"node_id"}},
		ToolType:         ToolTypeExpression,
		ModuleName:       "gcp",
		FunctionName:     "reset",
	}

	// Build diverse tool params with various types to validate DurableValue roundtrip
	pint := 99
	cp := customParam{ID: "abc", Code: 7}
	cpPtr := &customParam{ID: "xyz", Code: 11}
	toolParams := map[string]map[string]any{
		"gcp": {
			"node_id": "node-123",
		},
		"types": {
			"int":     42,
			"float":   3.14,
			"bool":    true,
			"slice":   []string{"a", "b"},
			"map":     map[string]int{"x": 1, "y": 2},
			"ptr_int": &pint,
			"nil_val": nil,
		},
		"custom": {
			"value": cp,
			"ptr":   cpPtr,
		},
	}

	wrapped := make(map[string]map[string]*scriptrt.DurableValue)
	for mod, kv := range toolParams {
		wrapped[mod] = make(map[string]*scriptrt.DurableValue)
		for k, v := range kv {
			wrapped[mod][k] = &scriptrt.DurableValue{Value: v}
		}
	}

	// Create workflow args with tools and wrapped params
	args := AgentWorkflowArgs{
		Choices:    map[string]string{"OK": "Everything is fine", "ERROR": "Something is wrong"},
		Tools:      []RegisteredTool{tool1, tool2},
		ToolParams: wrapped,
	}

	// Verify tools are in args
	if len(args.Tools) != 2 {
		t.Errorf("Expected 2 tools in args, got %d", len(args.Tools))
	}

	// Verify tools can be accessed by name after creating local map
	localTools := make(map[string]*RegisteredTool)
	for i := range args.Tools {
		localTools[args.Tools[i].Name] = &args.Tools[i]
	}

	if tool, ok := localTools["test_func_tool"]; !ok {
		t.Error("test_func_tool not found in local tools")
	} else if tool.ToolType != ToolTypeFunction {
		t.Errorf("Expected tool type %s, got %s", ToolTypeFunction, tool.ToolType)
	}

	if tool, ok := localTools["reset_node"]; !ok {
		t.Error("reset_node not found in local tools")
	} else if !tool.ApprovalRequired {
		t.Error("Expected reset_node to require approval")
	}

	b, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args failed: %v", err)
	}
	var decoded AgentWorkflowArgs
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal args failed: %v", err)
	}

	// Unwrap and validate types/values are preserved
	unwrapped := unwrapDurableValues(decoded)
	if got := unwrapped["gcp"]["node_id"]; got != "node-123" {
		t.Fatalf("node_id mismatch: %v", got)
	}
	if got := unwrapped["types"]["int"]; got != 42 {
		t.Fatalf("int mismatch: %v", got)
	}
	if got := unwrapped["types"]["float"]; got != 3.14 {
		t.Fatalf("float mismatch: %v", got)
	}
	if got := unwrapped["types"]["bool"]; got != true {
		t.Fatalf("bool mismatch: %v", got)
	}
	if got := unwrapped["types"]["slice"]; !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("slice mismatch: %v", got)
	}
	if got := unwrapped["types"]["map"]; !reflect.DeepEqual(got, map[string]int{"x": 1, "y": 2}) {
		t.Fatalf("map mismatch: %v", got)
	}
	if got := unwrapped["types"]["ptr_int"]; got == nil {
		t.Fatalf("ptr_int is nil")
	} else if v, ok := got.(*int); !ok || v == nil || *v != 99 {
		t.Fatalf("ptr_int mismatch: %T %v", got, got)
	}
	if got := unwrapped["types"]["nil_val"]; got != nil {
		t.Fatalf("nil_val expected nil, got %v", got)
	}

	// Validate custom struct round-trip
	if got := unwrapped["custom"]["value"]; !reflect.DeepEqual(got, cp) {
		t.Fatalf("custom value mismatch: %#v", got)
	}
	if got := unwrapped["custom"]["ptr"]; got == nil {
		t.Fatalf("custom ptr is nil")
	} else if v, ok := got.(*customParam); !ok || v == nil || v.ID != cpPtr.ID || v.Code != cpPtr.Code {
		t.Fatalf("custom ptr mismatch: %T %#v", got, got)
	}
}

func TestBuildRegisteredTool(t *testing.T) {
	tests := []struct {
		name           string
		toolName       string
		source         string
		wantToolType   string
		wantModuleName string
		wantFuncName   string
		wantErr        bool
	}{
		{
			name:           "simple expression tool",
			toolName:       "reset_gcp_node",
			source:         "gcp.reset(param('gcp', 'node_id'))",
			wantToolType:   ToolTypeExpression,
			wantModuleName: "gcp",
			wantFuncName:   "reset",
		},
		{
			name:     "expression with comment",
			toolName: "reset_node",
			source: `# Reset the node
	gcp.reset(param('gcp', 'node_id'))`,
			wantToolType:   ToolTypeExpression,
			wantModuleName: "gcp",
			wantFuncName:   "reset",
		},
		{
			name:     "function tool",
			toolName: "my_custom_tool",
			source: `def my_tool():
		'''My tool docstring'''
		return "result"`,
			wantToolType: ToolTypeFunction,
		},
		{
			name:     "invalid expression",
			toolName: "bad_tool",
			source:   "not a valid expression @#$",
			wantErr:  true,
		},
		{
			name:     "empty name",
			toolName: "",
			source:   "gcp.reset(param('gcp', 'node_id'))",
			wantErr:  true,
		},
		{
			name:     "expression tool with getattr",
			toolName: "getattr_tool",
			source:   "getattr(module, 'dangerous_method')()",
			wantErr:  true,
		},
		{
			name:     "function tool with dir()",
			toolName: "dir_func",
			source: `def dir_func():
		'''Directory listing'''
		return dir(module)`,
			wantErr: true,
		},
		{
			name:     "function with leading comment",
			toolName: "commented_func",
			source: `# This is a comment before the function
	def my_func():
		'''Function with leading comment'''
		return "result"`,
			wantToolType: ToolTypeFunction,
		},
		{
			name:           "expression that looks like function",
			toolName:       "tricky_expr",
			source:         `module.call("def something")`,
			wantToolType:   ToolTypeExpression,
			wantModuleName: "module",
			wantFuncName:   "call",
		},
		{
			name:     "function with unusual whitespace",
			toolName: "whitespace_func",
			source: `    def    spaced_func()   :
			'''Weird spacing'''
			return "ok"`,
			wantToolType: ToolTypeFunction,
		},
		{
			name:     "multi-line expression",
			toolName: "multiline_expr",
			source: `module.function(
		param("mod", "key1"),
		param("mod", "key2")
	)`,
			wantToolType:   ToolTypeExpression,
			wantModuleName: "module",
			wantFuncName:   "function",
		},
		{
			name:     "function missing docstring",
			toolName: "no_doc_func",
			source: `def no_doc():
		return "missing docstring"`,
			wantErr: true,
		},
		{
			name:     "function with args",
			toolName: "args_func",
			source: `def with_args(x):
		'''Has arguments'''
		return x`,
			wantErr: true,
		},
		{
			name:     "neither function nor valid call",
			toolName: "invalid_both",
			source:   `x = 5`,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			toolDef := ToolDefinition{
				Name:             tt.toolName,
				Source:           tt.source,
				ApprovalRequired: false,
			}

			tool, err := BuildRegisteredTool(toolDef)
			if (err != nil) != tt.wantErr {
				t.Errorf("BuildRegisteredTool() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if err == nil {

				if tool.ToolType != tt.wantToolType {
					t.Errorf("Tool.ToolType = %v, want %v", tool.ToolType, tt.wantToolType)
				}

				if tt.wantToolType == ToolTypeExpression {
					if tool.ModuleName != tt.wantModuleName {
						t.Errorf("Tool.ModuleName = %v, want %v", tool.ModuleName, tt.wantModuleName)
					}
					if tool.FunctionName != tt.wantFuncName {
						t.Errorf("Tool.FunctionName = %v, want %v", tool.FunctionName, tt.wantFuncName)
					}
				}
			}
		})
	}
}

// TestAgentToolsInSameScript verifies that agent can use tools defined in the same script
func TestAgentToolsInSameScript(t *testing.T) {
	// Create a script with tool functions
	scriptContents := `
def validate_host():
	'''Validate that a host is reachable'''
	return True

def restart_service():
	'''Restart a service on a node'''
	service_name = param("service", "name")
	return service_name + " restarted"

def check_disk_space():
	'''Check available disk space'''
	return {"free": "100GB", "used": "50GB"}
`

	script := &scriptrt.Script{
		Name:     "test.star",
		Contents: scriptContents,
	}

	tools := []any{
		"validate_host",
		map[string]any{
			"tool":              "restart_service",
			"approval_required": true,
		},
		"check_disk_space",
	}

	toolParams := map[string]map[string]any{
		"service": {
			"name": "nginx",
		},
	}

	registeredTools, err := buildAndValidateAllTools(nil, script, nil, tools, toolParams, false)
	if err != nil {
		t.Fatalf("buildAndValidateAllTools failed: %v", err)
	}

	// Verify we got all tools
	if len(registeredTools) != 3 {
		t.Fatalf("Expected 3 tools, got %d", len(registeredTools))
	}

	// Create a map for easier lookup
	toolMap := make(map[string]RegisteredTool)
	for _, tool := range registeredTools {
		toolMap[tool.Name] = tool
	}

	// Verify validate_host tool
	if tool, ok := toolMap["validate_host"]; !ok {
		t.Error("validate_host tool not found")
	} else {
		if tool.ApprovalRequired {
			t.Error("validate_host should not require approval")
		}
		if tool.ToolType != ToolTypeFunction {
			t.Errorf("Expected ToolTypeFunction, got %s", tool.ToolType)
		}
		if tool.Docstring != "Validate that a host is reachable" {
			t.Errorf("Unexpected docstring: %s", tool.Docstring)
		}
	}

	// Verify restart_service tool
	if tool, ok := toolMap["restart_service"]; !ok {
		t.Error("restart_service tool not found")
	} else {
		if !tool.ApprovalRequired {
			t.Error("restart_service should require approval")
		}
		if tool.ToolType != ToolTypeFunction {
			t.Errorf("Expected ToolTypeFunction, got %s", tool.ToolType)
		}
		// Verify it has the required param
		if params, ok := tool.RequiredParams["service"]; !ok || len(params) != 1 || params[0] != "name" {
			t.Errorf("Expected service.name param, got %v", tool.RequiredParams)
		}
	}

	// Verify check_disk_space tool
	if tool, ok := toolMap["check_disk_space"]; !ok {
		t.Error("check_disk_space tool not found")
	} else {
		if tool.ToolType != ToolTypeFunction {
			t.Errorf("Expected ToolTypeFunction, got %s", tool.ToolType)
		}
	}
}

// TestAgentToolsMixed verifies agent can use mix of function tools and inline expression tools
func TestAgentToolsMixed(t *testing.T) {
	// Create a script with some functions
	scriptContents := `
def validate_host():
	'''Validate that a host is reachable'''
	return True

def check_disk():
	'''Check disk space'''
	return {"free": "100GB"}
`

	script := &scriptrt.Script{
		Name:     "test.star",
		Contents: scriptContents,
	}

	tools := []any{
		"validate_host",
		"check_disk",
		map[string]any{
			"tool": "restart_node",
			"source": `def restart_node():
	'''Restart a node (inline tool)'''
	return "restarted"`,
			"approval_required": true,
		},
		map[string]any{
			"tool": "get_uptime",
			"source": `def get_uptime():
	'''Get system uptime (inline tool)'''
	node_id = param("node", "id")
	return node_id + " uptime: 5 days"`,
			"approval_required": false,
		},
	}

	toolParams := map[string]map[string]any{
		"node": {
			"id": "node-123",
		},
	}

	registeredTools, err := buildAndValidateAllTools(nil, script, nil, tools, toolParams, false)
	if err != nil {
		t.Fatalf("buildAndValidateAllTools failed: %v", err)
	}

	// Verify we got all tools
	if len(registeredTools) != 4 {
		t.Fatalf("Expected 4 tools, got %d", len(registeredTools))
	}

	// Create a map for easier lookup
	toolMap := make(map[string]RegisteredTool)
	for _, tool := range registeredTools {
		toolMap[tool.Name] = tool
	}

	// Verify function tools from script
	if tool, ok := toolMap["validate_host"]; !ok {
		t.Error("validate_host tool not found")
	} else if tool.ToolType != ToolTypeFunction {
		t.Errorf("validate_host: expected ToolTypeFunction, got %s", tool.ToolType)
	}

	if tool, ok := toolMap["check_disk"]; !ok {
		t.Error("check_disk tool not found")
	} else if tool.ToolType != ToolTypeFunction {
		t.Errorf("check_disk: expected ToolTypeFunction, got %s", tool.ToolType)
	}

	// Verify inline tools
	if tool, ok := toolMap["restart_node"]; !ok {
		t.Error("restart_node tool not found")
	} else {
		if tool.ToolType != ToolTypeFunction {
			t.Errorf("restart_node: expected ToolTypeFunction, got %s", tool.ToolType)
		}
		if !tool.ApprovalRequired {
			t.Error("restart_node should require approval")
		}
		if tool.Docstring != "Restart a node (inline tool)" {
			t.Errorf("Unexpected docstring: %s", tool.Docstring)
		}
	}

	if tool, ok := toolMap["get_uptime"]; !ok {
		t.Error("get_uptime tool not found")
	} else {
		if tool.ToolType != ToolTypeFunction {
			t.Errorf("get_uptime: expected ToolTypeFunction, got %s", tool.ToolType)
		}
		// Verify it has the required param
		if params, ok := tool.RequiredParams["node"]; !ok || len(params) != 1 || params[0] != "id" {
			t.Errorf("Expected node.id param, got %v", tool.RequiredParams)
		}
	}
}

// TestAgentToolNotFound verifies proper error when tool is not found
func TestAgentToolNotFound(t *testing.T) {
	// Create a script with some functions
	scriptContents := `
def validate_host():
	'''Validate that a host is reachable'''
	return True

def check_disk():
	'''Check disk space'''
	return {"free": "100GB"}
`

	script := &scriptrt.Script{
		Name:     "test.star",
		Contents: scriptContents,
	}

	tools := []any{
		"validate_host",
		"nonexistent_function",
	}

	toolParams := map[string]map[string]any{}

	// Build and validate tools - should fail (pass nil TLS for unit test)
	_, err := buildAndValidateAllTools(nil, script, nil, tools, toolParams, false)
	if err == nil {
		t.Fatal("Expected error when tool function not found, got nil")
	}

	// Verify error message mentions the missing function
	errMsg := err.Error()
	if !stringContains(errMsg, "nonexistent_function") {
		t.Errorf("Error message should mention 'nonexistent_function', got: %s", errMsg)
	}
	if !stringContains(errMsg, "not available") && !stringContains(errMsg, "not found") && !stringContains(errMsg, "not defined") {
		t.Errorf("Error message should mention function not found/unavailable, got: %s", errMsg)
	}
}

// TestThreadLocalStorageFunctions verifies ThreadLocalStorage function storage and retrieval
func TestThreadLocalStorageFunctions(t *testing.T) {
	// Create ThreadLocalStorage and test function storage
	tls := scriptrt.NewThreadLocalStorage("test-cluster", "test-dc")

	// Test SetFunctionSource and GetFunctionSources
	tls.SetFunctionSource("func1", `def func1():
	'''Function 1'''
	return "result1"`)

	tls.SetFunctionSource("func2", `def func2():
	'''Function 2'''
	return "result2"`)

	// Verify HasFunctionSources
	if !tls.HasFunctionSources() {
		t.Fatal("ThreadLocalStorage should have functions")
	}

	// Verify GetFunctionSources
	functions := tls.GetFunctionSources()
	if len(functions) != 2 {
		t.Fatalf("Expected 2 functions, got %d", len(functions))
	}

	if _, ok := functions["func1"]; !ok {
		t.Error("func1 not found in ThreadLocalStorage")
	}
	if _, ok := functions["func2"]; !ok {
		t.Error("func2 not found in ThreadLocalStorage")
	}
}

// TestAgentToolsWithThreadLocalStorage verifies that agent can use tools from ThreadLocalStorage (REPL scenario)
func TestAgentToolsWithThreadLocalStorage(t *testing.T) {
	// Create ThreadLocalStorage and populate with REPL functions
	tls := scriptrt.NewThreadLocalStorage("test-cluster", "test-dc")
	tls.SetFunctionSource("repl_tool1", `def repl_tool1():
	'''Tool 1 from REPL'''
	return "result1"`)

	tls.SetFunctionSource("repl_tool2", `def repl_tool2():
	'''Tool 2 from REPL'''
	param1 = param("module1", "key1")
	return "result2 with " + param1`)

	// No script (REPL scenario)
	var parentScript *scriptrt.Script = nil

	// Define tools referencing the REPL functions
	tools := []any{
		"repl_tool1",
		map[string]any{
			"tool":              "repl_tool2",
			"approval_required": true,
		},
	}

	toolParams := map[string]map[string]any{
		"module1": {
			"key1": "value1",
		},
	}

	// Build and validate tools using ThreadLocalStorage
	registeredTools, err := buildAndValidateAllTools(tls, parentScript, nil, tools, toolParams, false)
	if err != nil {
		t.Fatalf("buildAndValidateAllTools failed: %v", err)
	}

	// Verify we got both tools
	if len(registeredTools) != 2 {
		t.Fatalf("Expected 2 tools, got %d", len(registeredTools))
	}

	// Verify tool1
	if registeredTools[0].Name != "repl_tool1" {
		t.Errorf("Tool 1 name mismatch: got %q", registeredTools[0].Name)
	}
	if registeredTools[0].Docstring != "Tool 1 from REPL" {
		t.Errorf("Tool 1 docstring mismatch: got %q", registeredTools[0].Docstring)
	}

	// Verify tool2
	if registeredTools[1].Name != "repl_tool2" {
		t.Errorf("Tool 2 name mismatch: got %q", registeredTools[1].Name)
	}
	if registeredTools[1].ApprovalRequired != true {
		t.Error("Tool 2 should require approval")
	}
	if len(registeredTools[1].RequiredParams["module1"]) != 1 || registeredTools[1].RequiredParams["module1"][0] != "key1" {
		t.Errorf("Tool 2 required params mismatch: got %v", registeredTools[1].RequiredParams)
	}
}

// TestAgentToolsInLoadedScripts verifies that agent can resolve tools defined in loaded dependency scripts.
func TestAgentToolsInLoadedScripts(t *testing.T) {
	parent := &scriptrt.Script{
		Name:     "root.star",
		Contents: "load(\"dep.star\", \"dep_tool\")\n\ndef root_fn():\n\t'''Root fn'''\n\treturn True\n",
	}
	dep := &scriptrt.Script{
		Name: "dep.star",
		Contents: `
def dep_tool():
	'''Tool defined in a loaded script'''
	return "ok"
`,
	}

	tools := []any{"dep_tool"}
	toolParams := map[string]map[string]any{}

	got, err := buildAndValidateAllTools(nil, parent, []*scriptrt.Script{dep}, tools, toolParams, false)
	if err != nil {
		t.Fatalf("buildAndValidateAllTools failed: %v", err)
	}
	if len(got) != 1 || got[0].Name != "dep_tool" {
		t.Fatalf("expected [dep_tool], got %#v", got)
	}
	if got[0].Docstring != "Tool defined in a loaded script" {
		t.Fatalf("unexpected docstring: %q", got[0].Docstring)
	}
}

// TestAgentToolMissingFromClosure verifies tools must be explicitly bound in the root script.
func TestAgentToolMissingFromClosure(t *testing.T) {
	parent := &scriptrt.Script{
		Name:     "root.star",
		Contents: "def root_fn():\n\t'''Root fn'''\n\treturn True\n",
	}
	dep := &scriptrt.Script{
		Name:     "dep.star",
		Contents: "def dep_other():\n\t'''Other'''\n\treturn True\n\ndef hidden_tool():\n\t'''Hidden'''\n\treturn True\n",
	}

	tools := []any{"missing_tool"}
	toolParams := map[string]map[string]any{}

	_, err := buildAndValidateAllTools(nil, parent, []*scriptrt.Script{dep}, tools, toolParams, false)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !stringContains(err.Error(), "missing_tool") {
		t.Fatalf("error should mention missing tool name, got: %v", err)
	}
}

// TestAgentToolNotLoadedFromDep verifies that functions in dependency scripts are not tools unless loaded into root.
func TestAgentToolNotLoadedFromDep(t *testing.T) {
	parent := &scriptrt.Script{
		Name: "root.star",
		Contents: `
load("dep.star", "dep_other")
`,
	}
	dep := &scriptrt.Script{
		Name: "dep.star",
		Contents: `
def dep_other():
	'''Loaded ok'''
	return True

def hidden_tool():
	'''Should not be allowed unless loaded'''
	return True
`,
	}

	tools := []any{"hidden_tool"}
	toolParams := map[string]map[string]any{}

	_, err := buildAndValidateAllTools(nil, parent, []*scriptrt.Script{dep}, tools, toolParams, false)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !stringContains(err.Error(), "hidden_tool") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestAgentToolSecondLoadWins verifies we mimic Starlark-style last-write-wins for repeated load() bindings.
func TestAgentToolSecondLoadWins(t *testing.T) {
	parent := &scriptrt.Script{
		Name: "root.star",
		Contents: `
load("b.star", "help")
load("c.star", "help")
`,
	}
	b := &scriptrt.Script{
		Name: "b.star",
		Contents: `
def help():
	'''From b'''
	return "b"
`,
	}
	c := &scriptrt.Script{
		Name: "c.star",
		Contents: `
def help():
	'''From c'''
	return "c"
`,
	}

	tools := []any{"help"}
	toolParams := map[string]map[string]any{}

	got, err := buildAndValidateAllTools(nil, parent, []*scriptrt.Script{b, c}, tools, toolParams, false)
	if err != nil {
		t.Fatalf("buildAndValidateAllTools failed: %v", err)
	}
	if len(got) != 1 || got[0].Name != "help" {
		t.Fatalf("expected [help], got %#v", got)
	}
	// Should resolve to c.star's docstring.
	if got[0].Docstring != "From c" {
		t.Fatalf("expected docstring from c, got %q", got[0].Docstring)
	}
}

// TestBuildRegisteredToolFromREPLFunction verifies building tools from REPL function sources
func TestBuildRegisteredToolFromREPLFunction(t *testing.T) {
	// Test building a tool from a function source (as would be stored in ThreadLocalStorage)
	toolDef := ToolDefinition{
		Name: "repl_tool",
		Source: `def repl_tool():
	'''A tool defined in REPL'''
	service = param("service", "name")
	return "Tool executed for " + service`,
		ApprovalRequired: false,
	}

	tool, err := BuildRegisteredTool(toolDef)
	if err != nil {
		t.Fatalf("BuildRegisteredTool failed: %v", err)
	}

	// Verify tool properties
	if tool.Name != "repl_tool" {
		t.Errorf("Tool name mismatch: got %q, expected 'repl_tool'", tool.Name)
	}
	if tool.Docstring != "A tool defined in REPL" {
		t.Errorf("Tool docstring mismatch: got %q", tool.Docstring)
	}
	if tool.ToolType != ToolTypeFunction {
		t.Errorf("Tool type mismatch: got %q, expected %q", tool.ToolType, ToolTypeFunction)
	}

	// Verify required params were extracted
	if len(tool.RequiredParams["service"]) != 1 || tool.RequiredParams["service"][0] != "name" {
		t.Errorf("Tool required params mismatch: got %v", tool.RequiredParams)
	}
}

// Localized guard on the Starlark binding contract — Attrs() key changes
// fail here instead of three layers down via JSON roundtrip.
func TestAgentWorkflowResults_Attrs(t *testing.T) {
	r := &AgentWorkflowResults{
		Choice:               "GPU",
		Description:          "thermal pattern",
		IterationsToChoice:   3,
		TotalErrors:          0,
		MaxIterationsReached: false,
		TokensInput:          8400,
		TokensOutput:         420,
		Model:                "gpt-4o",
		EffortLevel:          "high",
		AgentLabel:           "screentest-classification",
	}

	got := r.Attrs()
	expected := []string{
		"choice", "description", "iterations_to_choice", "total_errors", "max_iterations_reached",
		"tokens_input", "tokens_output", "model", "effort_level", "agent_label",
		"reflection_gaps", "reflection_handoff",
	}
	for _, key := range expected {
		if _, ok := got[key]; !ok {
			t.Errorf("Attrs() missing key %q", key)
		}
	}
	if len(got) != len(expected) {
		t.Errorf("Attrs() key count: got %d, want %d", len(got), len(expected))
	}

	// Verify snake_case wire tags reach a scriptResult-style decoder.
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("Marshal AgentWorkflowResults: %v", err)
	}
	for _, key := range []string{`"tokens_input":8400`, `"tokens_output":420`, `"model":"gpt-4o"`, `"effort_level":"high"`, `"agent_label":"screentest-classification"`} {
		if !stringContains(string(data), key) {
			t.Errorf("JSON missing %q in %s", key, string(data))
		}
	}
}

// Mock script loader for testing

func stringContains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || findSubstring(s, substr))
}

func findSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

type mockDescribeClient struct {
	client.Client
	resp *workflowservice.DescribeWorkflowExecutionResponse
	err  error
}

func (m *mockDescribeClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return m.resp, m.err
}

func TestHostnameFromParentSearchAttribute(t *testing.T) {
	mustPayload := func(v any) *commonpb.Payload {
		p, err := converter.GetDefaultDataConverter().ToPayload(v)
		if err != nil {
			t.Fatalf("ToPayload: %v", err)
		}
		return p
	}
	strPtr := func(s string) *string { return &s }
	respWithAttrs := func(attrs map[string]*commonpb.Payload) *workflowservice.DescribeWorkflowExecutionResponse {
		return &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: attrs},
			},
		}
	}

	parentID := "wf-parent"
	runID := "run-parent"

	tests := []struct {
		name             string
		parentWorkflowID *string
		parentRunID      *string
		client           client.Client
		want             *string
	}{
		{
			name:             "nil parent workflow id",
			parentWorkflowID: nil,
		},
		{
			name:             "empty parent workflow id",
			parentWorkflowID: strPtr(""),
		},
		{
			name:             "describe error",
			parentWorkflowID: &parentID,
			parentRunID:      &runID,
			client:           &mockDescribeClient{err: errors.New("boom")},
		},
		{
			name:             "nil search attributes",
			parentWorkflowID: &parentID,
			client: &mockDescribeClient{resp: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{},
			}},
		},
		{
			name:             "hostname key absent",
			parentWorkflowID: &parentID,
			client:           &mockDescribeClient{resp: respWithAttrs(map[string]*commonpb.Payload{"OtherKey": mustPayload("x")})},
		},
		{
			name:             "payload decode failure",
			parentWorkflowID: &parentID,
			client:           &mockDescribeClient{resp: respWithAttrs(map[string]*commonpb.Payload{"Hostname": {Data: []byte("not-json")}})},
		},
		{
			name:             "empty hostname",
			parentWorkflowID: &parentID,
			client:           &mockDescribeClient{resp: respWithAttrs(map[string]*commonpb.Payload{"Hostname": mustPayload("")})},
		},
		{
			name:             "happy path",
			parentWorkflowID: &parentID,
			parentRunID:      &runID,
			client:           &mockDescribeClient{resp: respWithAttrs(map[string]*commonpb.Payload{"Hostname": mustPayload("host-01")})},
			want:             strPtr("host-01"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := hostnameFromParentSearchAttribute(context.Background(), tc.client, slogt.New(t), tc.parentWorkflowID, tc.parentRunID)
			if (got == nil) != (tc.want == nil) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if got != nil && *got != *tc.want {
				t.Errorf("got %q, want %q", *got, *tc.want)
			}
		})
	}
}
