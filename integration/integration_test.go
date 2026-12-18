// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	sdlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// TimingCheck holds expected timing data for validation
type TimingCheck struct {
	ScheduledEventID int64
	Attempt          int32
	// We don't check exact times, just their presence and relationship
}

// TestStarlarkWithArgs tests a Starlark workflow that accepts arguments
func TestStarlarkWithArgs(t *testing.T) {
	t.Parallel()
	// Create a test environment
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("args_test.star", `
# Test script that handles arguments
def processArgs(name, count):
    """
    Process the arguments and return a result
    
    Args:
        name: string, The name to greet
        count: int, The count to increment
    
    Returns:
        string: A greeting message
    """

    # Validate arguments
    if not name or name == "":
        fail("Name argument is required")
    
    # Convert count to int if it's a string
    if type(count) == "string":
        count = int(count)
    
    # Process the arguments
    result = "Hello, " + name + "! Count: " + str(count)
    return result

register_workflow(processArgs)
		`),
	)

	// Prepare arguments
	args := map[string]interface{}{
		"name":  "Starlark",
		"count": 42,
	}

	// Run the workflow
	workflowRun := env.RunWorkflow("args_test.star", "processArgs", args)

	// Wait for completion
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	val, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), fmt.Sprintf("%s:%s", "processArgs", scriptrt.WorkFlowQueryName))
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	var result string
	err = val.Get(&result)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	// Verify result
	expectedResult := "Hello, Starlark! Count: 42"
	if result != expectedResult {
		t.Errorf("Expected '%s', got '%s'", expectedResult, result)
	}
}

func TestBasicStarlarkScripts(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
	)

	t.Run("BasicAssert", func(t *testing.T) {
		t.Parallel()
		err := env.AddScript("shared_temporal.star", `
# Simple test script for shared Temporal
def boop():
	testing.assert(True, True)

register_workflow(boop)
		`)
		if err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("shared_temporal.star", "boop", nil)
		err = workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Failed to get workflow result: %v", err)
		}
	})

	t.Run("UnknownClusterAndDatacenter", func(t *testing.T) {
		t.Parallel()
		err := env.AddScript("cluster_id_unknown_test.star", `
def test_unknown_ids():
	testing.assert(cluster_id(), "")
	testing.assert(datacenter_id(), "")

register_workflow(test_unknown_ids)
		`)
		if err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("cluster_id_unknown_test.star", "test_unknown_ids", nil)
		err = workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Failed to get workflow result: %v", err)
		}
	})

	t.Run("KnownClusterAndDatacenter", func(t *testing.T) {
		t.Parallel()
		err := env.AddScript("cluster_id_known_test.star", `
def test_known_ids():
	testing.assert(cluster_id(), "cool-cluster")
	testing.assert(datacenter_id(), "cool-dc")

register_workflow(test_known_ids)
		`)
		if err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("cluster_id_known_test.star", "test_known_ids", nil, WithClusterID("cool-cluster"), WithDatacenterID("cool-dc"))
		err = workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Failed to get workflow result: %v", err)
		}
	})
}

func TestBasicStarlarkBackslashEscapeError(t *testing.T) {
	t.Parallel()
	// Create a test environment with shared Temporal
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("escape_test.star", `
def test_escapes():
    """
    A simple function demonstrating different escape characters.
    """
    # Basic escapes
    newline = "Line 1\nLine 2"
    tab = "Column 1\tColumn 2"
    quote = "He said, \"Hello!\""
    backslash = "This is a backslash: \\"

    # Unicode characters
    emoji = "Emoji: 😊"
    accented = "Accented: éàçü"
    cyrillic = "Cyrillic: Привет"
    japanese = "Japanese: こんにちは"

    # Combination
    combined = "Mix: \t\"你好\" 😊\\\nEnd"

    # Print statements (optional, mainly for visual confirmation if run)
    print(newline)
    print(tab)
    print(quote)
    print(backslash)
    print(emoji)
    print(accented)
    print(cyrillic)
    print(japanese)
    print(combined)

register_workflow(test_escapes)
		`),
	)

	// Run the workflow
	workflowRun := env.RunWorkflow("escape_test.star", "test_escapes", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestStringUtilsModule(t *testing.T) {
	t.Parallel()
	// Create a test environment with shared Temporal
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("stringutils", ``),
		WithScript("stringutils_test.star", `
def test_to_title():
	res = stringutils.to_title("le petit prince", lang="fr")
	testing.assert("Le Petit Prince", res)

def test_to_title2():
	res = stringutils.to_title("test* Test teSt!")
	testing.assert("Test* Test Test!", res)

def test_to_lower():
	res = stringutils.to_lower("TEST me Please!", lang="English")
	testing.assert("test me please!", res)
	testing.assert("i", stringutils.to_lower("I", lang="xx-invalid"))
	testing.assert("i", stringutils.to_lower("I", lang="french"))
	testing.assert("ı", stringutils.to_lower("I", lang="tr"))

def test_url_encode():
	res = stringutils.url_encode("Hello World!")
	testing.assert("Hello%20World%21", res)
	testing.assert("node%20a%2Fb%3Fc", stringutils.url_encode("node a/b?c"))

def test_regex_match():
	res = stringutils.regex_match("\\[[A-Z_]+\\]", "[A] In DCA Triage; some drain reason")
	testing.assert(True, res)

	res = stringutils.regex_match("\\[[A-Z_]+\\]", "some drain reason")
	testing.assert(False, res)



register_workflow(test_to_title)
register_workflow(test_to_title2)
register_workflow(test_to_lower)
register_workflow(test_url_encode)
register_workflow(test_regex_match)
`),
	)

	for _, wf := range []string{"test_to_title", "test_to_title2", "test_to_lower", "test_url_encode", "test_regex_match"} {
		t.Run(wf, func(t *testing.T) {
			workflowRun := env.RunWorkflow("stringutils_test.star", wf, nil)
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestQueryStatusAndReturnValue(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithScript("test.star", `
def coolStuff():
	print("hello from starlark")

def returnFunc():
	"""This function returns a number for test.

  	Returns:
    	int:result of the function.
    """
	return 123456

def coolStuff2():
	print("hello from starlark 2")

def returnFunc2():
	"""Returns:
    	string:result of the function.
    """
	return "Test return value"

def coolStuff3():
	print("hello from starlark 3")

def returnFunc3():
    """This function returns a dict for test.

  	Returns:
    	dict:result of the function.
    """

    # Create a hardcoded dictionary
    result = {
        "stringKey": "value1",
		"floatKey": 1.12,
        "boolKey": True,
		"intKey": 1234
    }
    
    return result

def coolStuff4():
	print("hello from starlark 4")

def returnFunc4():
    """This function returns a list for test.

    Returns:
        tuple: result of the function.
    """
    animals = ("buffalo", "bear")
    return animals

register_workflow(coolStuff, query=returnFunc)
register_workflow(coolStuff2, query=returnFunc2)
register_workflow(coolStuff3, query=returnFunc3)
register_workflow(coolStuff4, query=returnFunc4)

def typed_args(name, count, ratio, enabled, items, meta):
    """Round-trip typed arguments and derived values.

    Args:
        name: string, name
        count: int, count
        ratio: float, ratio
        enabled: bool, enabled
        items: list[any], items
        meta: any, metadata

    Returns:
        dict: values, runtime types and arithmetic
    """
    return {"values": [name, count, ratio, enabled, items, meta],
            "types": [type(name), type(count), type(ratio), type(enabled), type(items), type(meta)],
            "next": count + 1, "half": ratio / 2, "pair": (name, count)}

register_workflow(typed_args)`))

	workflows := []struct {
		name          string
		function      string
		expectedQuery any
	}{
		{"coolStuff", "returnFunc", float64(123456)},
		{"coolStuff2", "returnFunc2", "Test return value"},
		{"coolStuff3", "returnFunc3", map[string]any{"boolKey": true, "floatKey": 1.12, "intKey": float64(1234), "stringKey": "value1"}},
		{"coolStuff4", "returnFunc4", []any{"buffalo", "bear"}},
		{"typed_args", "typed_args", map[string]any{
			"values": []any{"node", float64(41), 0.5, true, []any{"one", float64(2)}, map[string]any{"nested": true}},
			"types":  []any{"string", "int", "float", "bool", "list", "dict"},
			"next":   float64(42), "half": 0.25, "pair": []any{"node", float64(41)},
		}},
	}

	for _, wf := range workflows {
		var args map[string]any
		if wf.name == "typed_args" {
			args = map[string]any{
				"name": "node", "count": 41, "ratio": 0.5, "enabled": true,
				"items": []any{"one", 2}, "meta": map[string]any{"nested": true},
			}
		}
		workflowRun := env.RunWorkflow("test.star", wf.name, args)
		if err := workflowRun.Get(context.TODO(), nil); err != nil {
			t.Fatalf("Failed to get workflow run for %s: %v", wf.name, err)
		}

		var queryResult any
		if err := env.QueryWorkflow(workflowRun.GetID(), workflowRun.GetRunID(), wf.function, &queryResult); err != nil {
			t.Fatalf("Failed to get workflow query result for %s: %v", wf.name, err)
		}
		if !reflect.DeepEqual(queryResult, wf.expectedQuery) {
			t.Fatalf("Wrong output for %s: got %v, expected %v", wf.function, queryResult, wf.expectedQuery)
		}

		exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(context.TODO(), workflowRun.GetID(), workflowRun.GetRunID())
		if err != nil {
			t.Fatalf("Failed to get workflow execution for %s: %v", wf.name, err)
		}
		if exec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			t.Fatalf("Wrong workflow status for %s: got %s, expected WORKFLOW_EXECUTION_STATUS_COMPLETED", wf.name, exec.WorkflowExecutionInfo.Status)
		}
	}
}

func TestMaestroDynamicModuleNames(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("test.star", `
def coolStuff():
	print("hello but the module was loaded")
	print("jira_test")

register_workflow(coolStuff)`),
		WithModuleConfig("jira_test", `
  url = "http://jira_stub"
  token = "test-token"`),
	)

	workflowRun := env.RunWorkflow("test.star", "coolStuff", nil)
	if err := workflowRun.Get(context.TODO(), nil); err != nil {
		t.Fatal(err)
	}
}

// waitForScriptWorkflowRunningCount blocks until Temporal visibility reports at
// least want running script-workflow executions. Max concurrency checks use the
// same visibility query, so tests must not race ahead of indexing.
func waitForScriptWorkflowRunningCount(t *testing.T, env *TestEnvironment, scriptName, workflowName string, want int) {
	t.Helper()

	query := fmt.Sprintf(`ScriptWorkflowName = '%s/%s' AND ExecutionStatus = 'Running'`, scriptName, workflowName)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		countResp, err := env.TemporalService.GetClient().CountWorkflow(t.Context(), &workflowservice.CountWorkflowExecutionsRequest{
			Query: query,
		})
		if err != nil {
			t.Fatalf("failed to count running workflows for %s/%s: %v", scriptName, workflowName, err)
		}
		if int(countResp.GetCount()) >= want {
			return
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("context canceled waiting for %d running %s/%s workflows", want, scriptName, workflowName)
		case <-time.After(25 * time.Millisecond):
		}
	}

	countResp, err := env.TemporalService.GetClient().CountWorkflow(t.Context(), &workflowservice.CountWorkflowExecutionsRequest{
		Query: query,
	})
	got := 0
	if err == nil {
		got = int(countResp.GetCount())
	}
	t.Fatalf("timed out waiting for %d running %s/%s workflows, got %d", want, scriptName, workflowName, got)
}

func TestMaxConcurrencyWorkflows(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("max_concurrency_test.star", `
def sleepy_workflow(id):
    """
    A workflow that sleeps to stay active.
    
    Args:
        id: int, The workflow ID
        
    Returns:
        string: Completion message
    """
    # Sleep long enough for us to verify concurrency limit
    sleep("2s")
    return "Completed workflow " + str(id)

# Register with max_concurrency=3
register_workflow(sleepy_workflow, max_concurrency=3)
        `),
	)

	// We'll try to start more workflows than the max_concurrency limit
	const numAttempts = 7
	successfulRuns := make([]client.WorkflowRun, 0, numAttempts)
	rejectionCount := 0

	// Try to start several workflows and track successes vs. rejections
	for i := 0; i < numAttempts; i++ {
		run := env.RunWorkflow("max_concurrency_test.star", "sleepy_workflow", map[string]interface{}{
			"id": i,
		})

		if run == nil {
			t.Logf("Workflow %d was rejected due to concurrency limits as expected", i)
			rejectionCount++
		} else {
			successfulRuns = append(successfulRuns, run)
			waitForScriptWorkflowRunningCount(t, env, "max_concurrency_test.star", "sleepy_workflow", len(successfulRuns))
		}
	}

	// Verify we got exactly max_concurrency=3 successful workflows
	if got, want := len(successfulRuns), 3; got != want {
		t.Errorf("Expected exactly %d workflows to start successfully, got %d", want, got)
	}

	// Verify we got the expected number of rejections
	if got, want := rejectionCount, numAttempts-3; got != want {
		t.Errorf("Expected %d workflow rejections, got %d", want, got)
	}

	// Verify the successful workflows are actually running
	for i, run := range successfulRuns {
		exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), run.GetID(), run.GetRunID())
		if err != nil {
			t.Fatalf("Failed to describe workflow execution %d: %v", i, err)
		}

		if exec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Errorf("Expected workflow %d to be running, got status: %s", i, exec.WorkflowExecutionInfo.Status)
		}
	}

	// Wait for all started workflows to complete
	for i, run := range successfulRuns {
		var result string
		err := run.Get(t.Context(), &result)
		if err != nil {
			t.Fatalf("Workflow %d failed: %v", i, err)
		}
	}

	// After the first batch completes, try to start one more and verify it succeeds
	// This confirms the limit is on concurrent execution, not total execution
	finalRun := env.RunWorkflow("max_concurrency_test.star", "sleepy_workflow", map[string]interface{}{
		"id": 999,
	})

	if finalRun == nil {
		t.Errorf("Expected final workflow to start after others finished, but it was rejected")
	} else {
		// Wait for it to complete too
		err := finalRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Final workflow failed: %v", err)
		}
		t.Log("Final workflow completed successfully")
	}
}

// Track workflow run status for analysis
type runStatus struct {
	id       int
	run      client.WorkflowRun
	rejected bool
}

// TestMaxConcurrencyWorkflowsStreaming tests how max_concurrency behaves with workflows
// being submitted continuously over time.
func TestMaxConcurrencyWorkflowsStreaming(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("max_concurrency_streaming_test.star", `
def timed_workflow(id):
    """
    A workflow that sleeps for a configurable time based on ID.
    
    Args:
        id: int, The workflow ID
        
    Returns:
        string: Completion message
    """
    # Each workflow sleeps for a different duration based on ID
    # This creates a staggered completion pattern
    sleep_time = "1s"
    if id % 3 == 0:
        sleep_time = "1500ms"  
    elif id % 3 == 1:
        sleep_time = "2s"
    else:
        sleep_time = "2500ms"
        
    print("Workflow " + str(id) + " sleeping for " + sleep_time)
    sleep(sleep_time)
    return "Completed workflow " + str(id)

# Register with max_concurrency=3
register_workflow(timed_workflow, max_concurrency=3)
        `),
	)

	// We'll start 10 workflows with 500ms between each start attempt
	const numAttempts = 10

	statuses := make([]runStatus, numAttempts)
	acceptedCount := 0

	// Start workflows with a delay between each
	for i := 0; i < numAttempts; i++ {
		// Try to start workflow
		run := env.RunWorkflow("max_concurrency_streaming_test.star", "timed_workflow", map[string]interface{}{
			"id": i,
		})

		status := runStatus{id: i}

		if run == nil {
			status.rejected = true
		} else {
			status.run = run
			acceptedCount++
		}

		statuses[i] = status

		// Wait before starting next workflow
		time.Sleep(500 * time.Millisecond)
	}

	// Verify that concurrency limits were respected
	// At least some workflows should be accepted, and some rejected
	if acceptedCount == 0 {
		t.Errorf("All workflows were rejected, expected at least some to be accepted")
	}

	if acceptedCount == numAttempts {
		t.Errorf("All workflows were accepted, expected some to be rejected due to concurrency limits")
	}

	// Measure the maximum concurrent workflows at any point
	maxConcurrent := countMaxConcurrentWorkflows(env, statuses)
	if maxConcurrent > 3 {
		t.Errorf("Max concurrency limit exceeded: observed %d concurrent workflows (limit is 3)", maxConcurrent)
	}

	// Wait for all accepted workflows to complete
	for _, status := range statuses {
		if !status.rejected && status.run != nil {
			err := status.run.Get(env.ctx, nil)
			if err != nil {
				t.Logf("Workflow %d failed: %v", status.id, err)
			}
		}
	}
}

// countMaxConcurrentWorkflows checks how many workflows are currently running
// and returns the maximum number of concurrent workflows observed
func countMaxConcurrentWorkflows(env *TestEnvironment, statuses []runStatus) int {
	maxConcurrent := 0
	running := 0

	// Check statuses of all non-rejected workflows
	for _, status := range statuses {
		if status.rejected || status.run == nil {
			continue
		}

		// Check if it's still running
		exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(
			env.ctx, status.run.GetID(), status.run.GetRunID())
		if err != nil {
			continue
		}

		if exec.WorkflowExecutionInfo.Status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			running++
		}
	}

	if running > maxConcurrent {
		maxConcurrent = running
	}

	return maxConcurrent
}

// TestMultipleWorkflowConcurrencyLimits tests that different workflows in the same script
// can have different concurrency limits that are enforced independently.
func TestMultipleWorkflowConcurrencyLimits(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("multi_concurrency_test.star", `
# Define three workflows with different concurrency limits

def short_workflow(id):
    """
    A shorter-running workflow with lower concurrency limit.
    
    Args:
        id: int, The workflow ID
        
    Returns:
        string: Completion message
    """
    sleep("1s")
    return "Completed short workflow " + str(id)

def long_workflow(id):
    """
    A longer-running workflow with higher concurrency limit.
    
    Args:
        id: int, The workflow ID
        
    Returns:
        string: Completion message
    """
    sleep("2s")
    return "Completed long workflow " + str(id)
    
def unbound_workflow(id):
    """
    A workflow with no concurrency limit (unbound).
    
    Args:
        id: int, The workflow ID
        
    Returns:
        string: Completion message
    """
    sleep("500ms")
    return "Completed unbound workflow " + str(id)

# Register with different concurrency limits
register_workflow(short_workflow, max_concurrency=2)
register_workflow(long_workflow, max_concurrency=4)
register_workflow(unbound_workflow) # Default is max_concurrency=0 (unbound)
        `),
	)

	// Number of attempts for each workflow type
	const numAttempts = 6

	// Start short workflows (max_concurrency=2)
	shortRuns := make([]client.WorkflowRun, 0, numAttempts)
	for i := 0; i < numAttempts; i++ {
		run := env.RunWorkflow("multi_concurrency_test.star", "short_workflow", map[string]interface{}{
			"id": i,
		})

		if run != nil {
			shortRuns = append(shortRuns, run)
		}

		// Short delay between starts
		time.Sleep(100 * time.Millisecond)
	}

	// Start long workflows (max_concurrency=4)
	longRuns := make([]client.WorkflowRun, 0, numAttempts)
	for i := 0; i < numAttempts; i++ {
		run := env.RunWorkflow("multi_concurrency_test.star", "long_workflow", map[string]interface{}{
			"id": i,
		})

		if run != nil {
			longRuns = append(longRuns, run)
		}

		// Short delay between starts
		time.Sleep(100 * time.Millisecond)
	}

	// Start unbound workflows (no concurrency limit)
	unboundRuns := make([]client.WorkflowRun, 0, numAttempts)
	for i := 0; i < numAttempts; i++ {
		run := env.RunWorkflow("multi_concurrency_test.star", "unbound_workflow", map[string]interface{}{
			"id": i,
		})

		if run != nil {
			unboundRuns = append(unboundRuns, run)
		}

		// Short delay between starts
		time.Sleep(100 * time.Millisecond)
	}

	// Verify concurrency limits were respected
	if got, want := len(shortRuns), 2; got != want {
		t.Errorf("Short workflow: expected exactly %d workflows to start (max_concurrency=2), got %d", want, got)
	}

	if got, want := len(longRuns), 4; got != want {
		t.Errorf("Long workflow: expected exactly %d workflows to start (max_concurrency=4), got %d", want, got)
	}

	if got, want := len(unboundRuns), numAttempts; got != want {
		t.Errorf("Unbound workflow: expected exactly %d workflows to start (no limit), got %d", want, got)
	}

	// Wait for all workflows to complete
	for i, run := range shortRuns {
		err := run.Get(env.ctx, nil)
		if err != nil {
			t.Errorf("Short workflow %d failed: %v", i, err)
		}
	}

	for i, run := range longRuns {
		err := run.Get(env.ctx, nil)
		if err != nil {
			t.Errorf("Long workflow %d failed: %v", i, err)
		}
	}

	for i, run := range unboundRuns {
		err := run.Get(env.ctx, nil)
		if err != nil {
			t.Errorf("Unbound workflow %d failed: %v", i, err)
		}
	}

	// After all workflows are complete, verify we can start additional ones
	// (demonstrating that the limits are on concurrent executions)
	finalShortRun := env.RunWorkflow("multi_concurrency_test.star", "short_workflow", map[string]interface{}{
		"id": 999,
	})

	finalLongRun := env.RunWorkflow("multi_concurrency_test.star", "long_workflow", map[string]interface{}{
		"id": 999,
	})

	finalUnboundRun := env.RunWorkflow("multi_concurrency_test.star", "unbound_workflow", map[string]interface{}{
		"id": 999,
	})

	if finalShortRun == nil {
		t.Errorf("Failed to start additional short workflow after others completed")
	}

	if finalLongRun == nil {
		t.Errorf("Failed to start additional long workflow after others completed")
	}

	if finalUnboundRun == nil {
		t.Errorf("Failed to start additional unbound workflow after others completed")
	}

	// Wait for final workflows to complete
	if finalShortRun != nil {
		err := finalShortRun.Get(env.ctx, nil)
		if err != nil {
			t.Errorf("Final short workflow failed: %v", err)
		}
	}

	if finalLongRun != nil {
		err := finalLongRun.Get(env.ctx, nil)
		if err != nil {
			t.Errorf("Final long workflow failed: %v", err)
		}
	}

	if finalUnboundRun != nil {
		err := finalUnboundRun.Get(env.ctx, nil)
		if err != nil {
			t.Errorf("Final unbound workflow failed: %v", err)
		}
	}
}

func TestScriptDeletionCleansUpWorkflows(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("workflow_cleanup_test.star", `
def test_workflow():
    """A simple test workflow with circuit breaker.

    Returns:
        string: workflow result.
    """
    print("Test workflow executed")
    return "success"

def another_workflow():
    """Another test workflow.

    Returns:
        string: workflow result.
    """
    print("Another workflow executed") 
    return "also success"

# Register workflows with circuit breakers
register_workflow(test_workflow, circuit_breaker={"threshold": 3, "interval": "1m", "auto_reset": True}, max_concurrency=5)
register_workflow(another_workflow, circuit_breaker={"threshold": 2, "interval": "30s", "auto_reset": False}, max_concurrency=2)
        `),
		WithScript("keep_me.star", `
def keep_workflow():
    """This workflow should remain after other script is deleted.

    Returns:
        string: workflow result.
    """
    print("Keep workflow executed")
    return "kept"

register_workflow(keep_workflow, max_concurrency=3)
        `),
	)
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, "workflow_cleanup_test.star", "test_workflow")
	configData := "threshold=3&interval=1ms&auto_reset=true&reason=thisisatest"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}
	configURL = fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, "keep_me.star", "keep_workflow")
	configData = "threshold=2&interval=1ms&auto_reset=false&reason=thisisatest"
	resp, err = http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()

	// 1. Verify both scripts have workflows
	allWorkflows, err := env.Store.GetWorkflows(env.ctx)
	if err != nil {
		t.Fatalf("Failed to get workflows: %v", err)
	}

	// Should have 3 workflows total (2 from workflow_cleanup_test.star, 1 from keep_me.star)
	if len(allWorkflows) != 3 {
		t.Fatalf("Expected 3 workflows initially, got %d", len(allWorkflows))
	}

	// Count workflows per script
	workflowCleanupCount := 0
	keepMeCount := 0
	for _, wf := range allWorkflows {
		switch wf.ScriptName {
		case "workflow_cleanup_test.star":
			workflowCleanupCount++
		case "keep_me.star":
			keepMeCount++
		}
	}

	if workflowCleanupCount != 2 {
		t.Errorf("Expected 2 workflows for workflow_cleanup_test.star, got %d", workflowCleanupCount)
	}
	if keepMeCount != 1 {
		t.Errorf("Expected 1 workflow for keep_me.star, got %d", keepMeCount)
	}

	// 2. Verify circuit breaker configs exist
	info, err := env.Store.GetCircuitBreakerInfo(env.ctx, "workflow_cleanup_test.star", "test_workflow")
	if err != nil {
		t.Fatalf("Failed to get circuit breaker info: %v", err)
	}
	if info.Threshold != 3 {
		t.Errorf("Expected threshold 3, got %d", info.Threshold)
	}

	// 3. Create some circuit breaker state by tripping a breaker
	for i := 0; i <= 3; i++ {
		env.Store.CheckIncrementAndTripCircuitBreaker(env.ctx, "workflow_cleanup_test.star", "test_workflow")
	}

	// Verify the breaker is tripped
	info, err = env.Store.GetCircuitBreakerInfo(env.ctx, "workflow_cleanup_test.star", "test_workflow")
	if err != nil {
		t.Fatalf("Failed to get circuit breaker info after tripping: %v", err)
	}
	if info.State != store.CircuitBreakerStateTripped {
		t.Errorf("Expected breaker to be tripped, got %s", info.State)
	}

	// 4. Properly delete the script and its workflows using the enhanced ArchiveScriptsByName method
	err = env.Store.ArchiveScriptsByName(env.ctx, "workflow_cleanup_test.star", store.DefaultUser)
	if err != nil {
		t.Fatalf("Failed to archive script and workflows: %v", err)
	}

	// 5. Verify script is archived
	_, err = env.Store.GetLatestVersionOfScript(env.ctx, "workflow_cleanup_test.star")
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Errorf("Expected script to be archived, but got: %v", err)
	}

	// 6. Verify workflows are gone
	_, err = env.Store.GetWorkflow(env.ctx, "workflow_cleanup_test.star", "test_workflow")
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Errorf("Expected test_workflow to be deleted, got: %v", err)
	}

	_, err = env.Store.GetWorkflow(env.ctx, "workflow_cleanup_test.star", "another_workflow")
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Errorf("Expected another_workflow to be deleted, got: %v", err)
	}

	// 7. Verify circuit breaker info is gone
	_, err = env.Store.GetCircuitBreakerInfo(env.ctx, "workflow_cleanup_test.star", "test_workflow")
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Errorf("Expected circuit breaker info to be deleted, got: %v", err)
	}

	// 8. Verify the other script's workflow is unaffected
	keepWorkflow, err := env.Store.GetWorkflow(env.ctx, "keep_me.star", "keep_workflow")
	if err != nil {
		t.Fatalf("The other script's workflow should still exist: %v", err)
	}
	if keepWorkflow.ScriptName != "keep_me.star" {
		t.Errorf("Other workflow's script name changed: expected keep_me.star, got %s", keepWorkflow.ScriptName)
	}

	// 9. Verify GetWorkflows returns the kept workflow
	remainingWorkflows, err := env.Store.GetWorkflows(env.ctx)
	if err != nil {
		t.Fatalf("Failed to get remaining workflows: %v", err)
	}
	if len(remainingWorkflows) != 1 {
		t.Fatalf("Expected 1 remaining workflow, got %d", len(remainingWorkflows))
	}
	if remainingWorkflows[0].ScriptName != "keep_me.star" {
		t.Errorf("Remaining workflow should be from keep_me.star, got %s", remainingWorkflows[0].ScriptName)
	}
}

// callableTestModule is a simple module for testing callable passing.
type callableTestModule struct{}

func (m *callableTestModule) Doc() string { return "Module for testing callable passing" }
func (m *callableTestModule) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"take_callable": scriptrt.MakeStarFn(
			"Calls a callable if provided.",
			[]scriptrt.Param{
				{Name: "cb", Doc: "A callable to call.", Optional: true},
			},
			[]scriptrt.Return{{Name: "result", Doc: "The result of the call or a default string."}},
			func(thread *starlark.Thread, cb starlark.Callable) (starlark.Value, error) {
				if cb == nil {
					return starlark.String("nil callback received"), nil
				}
				// Call the provided function with no arguments
				return starlark.Call(thread, cb, nil, nil)
			},
		),
		"go_callback": scriptrt.MakeStarFn(
			"A simple Go function to be used as a callback.",
			[]scriptrt.Param{},
			[]scriptrt.Return{{Name: "result", Doc: "A fixed string."}},
			func(thread *starlark.Thread) (starlark.Value, error) {
				return starlark.String("go callback says hi"), nil
			},
		),
	}
}

func TestCallablePassing(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModule("callabletest", &callableTestModule{}),
		WithModuleConfig("testing", ``),
		WithScript("callable_test.star", `
def test_callable():
    """
    Tests passing callables (functions) to other functions.
    
    This verifies:
    1. A Go function can take an optional callable.
    2. The default value for the callable is None.
    3. A Go function can be passed as a callable.
    4. A Starlark function can be passed as a callable.
    """

    # Case 1: Call with no argument. Should receive None.
    res1 = callabletest.take_callable()
    testing.assert("nil callback received", res1)

    # Case 2: Pass a Go function back as a callable.
    res2 = callabletest.take_callable(cb=callabletest.go_callback)
    testing.assert("go callback says hi", res2)

    # Case 3: Pass a Starlark function as a callable.
    def starlark_callback():
        return "starlark callback says hi"

    res3 = callabletest.take_callable(cb=starlark_callback)
    testing.assert("starlark callback says hi", res3)

register_workflow(test_callable)
`))

	workflowRun := env.RunWorkflow("callable_test.star", "test_callable", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestMaestroKwargResultType(t *testing.T) {
	t.Parallel()

	// Create a module that has functions that can fail
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("risky_operations", ``),
		WithModule("risky_operations", scriptrt.ModuleFunc("Module with operations that can fail",
			func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
				return scriptrt.StarDict{
					"divide": scriptrt.MakeStarFn(
						"Divides two numbers, fails on division by zero",
						[]scriptrt.Param{
							{Name: "a", Doc: "Numerator"},
							{Name: "b", Doc: "Denominator"},
						},
						[]scriptrt.Return{{Name: "result", Doc: "The division result"}},
						func(thread *starlark.Thread, a, b float64) (float64, error) {
							if b == 0 {
								return 0, fmt.Errorf("division by zero")
							}
							return a / b, nil
						},
					),
					"parse_json": scriptrt.MakeStarFn(
						"Parses JSON string, fails on invalid JSON",
						[]scriptrt.Param{
							{Name: "json_str", Doc: "JSON string to parse"},
						},
						[]scriptrt.Return{{Name: "result", Doc: "Parsed JSON as dict"}},
						func(thread *starlark.Thread, jsonStr string) (map[string]interface{}, error) {
							var result map[string]interface{}
							err := json.Unmarshal([]byte(jsonStr), &result)
							if err != nil {
								return nil, fmt.Errorf("invalid JSON: %w", err)
							}
							return result, nil
						},
					),
					"fetch_user": scriptrt.MakeStarFn(
						"Fetches user by ID, fails if user not found",
						[]scriptrt.Param{
							{Name: "user_id", Doc: "User ID to fetch"},
						},
						[]scriptrt.Return{{Name: "user", Doc: "User data"}},
						func(thread *starlark.Thread, userID int) (map[string]interface{}, error) {
							// Simulate a user database
							users := map[int]map[string]interface{}{
								1: {"id": 1, "name": "Alice", "email": "alice@example.com"},
								2: {"id": 2, "name": "Bob", "email": "bob@example.com"},
							}

							user, exists := users[userID]
							if !exists {
								return nil, fmt.Errorf("user not found: %d", userID)
							}
							return user, nil
						},
					),
				}
			})),
		WithScript("test_without_result.star", `
# This workflow will fail when it encounters an error
def workflow_that_fails():
    """Workflow that fails on division by zero

    Returns:
        string: workflow result.
    """
    
    # This works fine
    result1 = risky_operations.divide(10, 2)
    print("10 / 2 = " + str(result1))
    
    # This will cause the workflow to fail
    result2 = risky_operations.divide(10, 0)  # This throws an error!
    print("This line never executes")
    
    return "Success"

register_workflow(workflow_that_fails)
`),
		WithScript("test_with_result.star", `
# This workflow handles errors gracefully using Result types
def workflow_with_result_handling():
    """Workflow that handles errors using Result types

    Returns:
        list: workflow result.
    """
    
    results = []
    
    # Normal division - returns Ok result
    result1 = risky_operations.divide(10, 2, maestro={"use_result": True})
    if result1.is_ok():
        results.append("10 / 2 = " + str(result1.unwrap()))
    
    # Division by zero - returns Err result instead of failing
    result2 = risky_operations.divide(10, 0, maestro={"use_result": True})
    if result2.is_err():
        results.append("Division failed: " + str(result2.error))
        # We can provide a default value
        safe_value = result2.unwrap_or(0)
        results.append("Using default value: " + str(safe_value))
    
    # Parse valid JSON
    valid_json = risky_operations.parse_json('{"key": "value"}', maestro={"use_result": True})
    if valid_json.is_ok():
        data = valid_json.unwrap()
        results.append("Parsed JSON successfully: " + str(data))
    
    # Parse invalid JSON - doesn't fail the workflow
    invalid_json = risky_operations.parse_json('not json', maestro={"use_result": True})
    if invalid_json.is_err():
        results.append("JSON parsing failed: " + str(invalid_json.error))
    
    # Fetch existing user
    user1 = risky_operations.fetch_user(1, maestro={"use_result": True})
    if user1.is_ok():
        user_data = user1.unwrap()
        results.append("Found user: " + user_data["name"])
    
    # Fetch non-existing user - returns Err instead of failing
    user999 = risky_operations.fetch_user(999, maestro={"use_result": True})
    if user999.is_err():
        results.append("User lookup failed: " + str(user999.error))
    
    return results

def workflow_with_result_chaining():
    """Workflow that demonstrates Result chaining patterns

    Returns:
        dict: workflow result.
    """
    
    # Chain multiple operations that might fail
    def safe_divide_and_format(a, b):
        result = risky_operations.divide(a, b, maestro={"use_result": True})
        if result.is_ok():
            value = result.unwrap()
            return ok("{} / {} = {}".format(a, b, value))
        else:
            return err("Cannot divide {} by {}".format(a, b))
    
    operations = [
        safe_divide_and_format(10, 2),
        safe_divide_and_format(20, 4),
        safe_divide_and_format(15, 0),  # This one fails
        safe_divide_and_format(100, 10),
    ]
    
    # Collect all successful results
    successes = []
    failures = []
    
    for op in operations:
        if op.is_ok():
            successes.append(op.unwrap())
        else:
            failures.append(op.error)
    
    return {
        "successes": successes,
        "failures": failures,
        "total_operations": len(operations),
        "success_rate": float(len(successes)) / float(len(operations))
    }

register_workflow(workflow_with_result_handling)
register_workflow(workflow_with_result_chaining)
`),
	)

	// Test 1: Show that without Result type, the workflow fails
	t.Run("workflow_fails_without_result_type", func(t *testing.T) {
		workflowRun := env.RunWorkflow("test_without_result.star", "workflow_that_fails", nil)
		err := workflowRun.Get(t.Context(), nil)

		// We expect this to fail
		if err == nil {
			t.Fatal("Expected workflow to fail on division by zero, but it succeeded")
		}

		// Verify the error is about division by zero
		if !strings.Contains(err.Error(), "division by zero") {
			t.Errorf("Expected error to contain 'division by zero', got: %v", err)
		}
	})

	// Test 2: Show that with Result type, the workflow succeeds and handles errors gracefully
	t.Run("workflow_succeeds_with_result_type", func(t *testing.T) {
		workflowRun := env.RunWorkflow("test_with_result.star", "workflow_with_result_handling", nil)

		// This should succeed even though we have operations that would normally fail
		err := workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Workflow should succeed with Result type handling: %v", err)
		}

		// Query the result
		var results []interface{}
		val, err := env.TemporalService.GetClient().QueryWorkflow(
			t.Context(),
			workflowRun.GetID(),
			workflowRun.GetRunID(),
			fmt.Sprintf("%s:%s", "workflow_with_result_handling", scriptrt.WorkFlowQueryName),
		)
		if err != nil {
			t.Fatalf("Failed to query workflow result: %v", err)
		}

		err = val.Get(&results)
		if err != nil {
			t.Fatalf("Failed to get query result: %v", err)
		}

		// Verify we got expected results
		expectedMessages := []string{
			"10 / 2 = 5",
			"Division failed: division by zero",
			"Using default value: 0",
			"Parsed JSON successfully:",
			"JSON parsing failed:",
			"Found user: Alice",
			"User lookup failed: user not found: 999",
		}

		for _, expected := range expectedMessages {
			found := false
			for _, result := range results {
				if resultStr, ok := result.(string); ok && strings.Contains(resultStr, expected) {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("Expected to find message containing '%s' in results", expected)
			}
		}
	})

	// Test 3: Test Result chaining patterns
	t.Run("workflow_with_result_chaining", func(t *testing.T) {
		workflowRun := env.RunWorkflow("test_with_result.star", "workflow_with_result_chaining", nil)

		err := workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Workflow should succeed with Result chaining: %v", err)
		}

		// Query the result
		var result map[string]interface{}
		val, err := env.TemporalService.GetClient().QueryWorkflow(
			t.Context(),
			workflowRun.GetID(),
			workflowRun.GetRunID(),
			fmt.Sprintf("%s:%s", "workflow_with_result_chaining", scriptrt.WorkFlowQueryName),
		)
		if err != nil {
			t.Fatalf("Failed to query workflow result: %v", err)
		}

		err = val.Get(&result)
		if err != nil {
			t.Fatalf("Failed to get query result: %v", err)
		}

		// Verify the chaining results
		successes, ok := result["successes"].([]interface{})
		if !ok {
			t.Fatal("Expected successes to be a list")
		}

		failures, ok := result["failures"].([]interface{})
		if !ok {
			t.Fatal("Expected failures to be a list")
		}

		// We should have 3 successes and 1 failure
		if len(successes) != 3 {
			t.Errorf("Expected 3 successful operations, got %d", len(successes))
		}

		if len(failures) != 1 {
			t.Errorf("Expected 1 failed operation, got %d", len(failures))
		}

		// Check success rate
		successRate, ok := result["success_rate"].(float64)
		if !ok {
			t.Fatal("Expected success_rate to be a float")
		}

		expectedRate := 0.75 // 3 out of 4 operations succeeded
		if successRate != expectedRate {
			t.Errorf("Expected success rate of %f, got %f", expectedRate, successRate)
		}
	})
}

func TestScriptWorkflowControl(t *testing.T) {
	t.Parallel()

	cleaner := &testSessionCleaner{t: t}

	// Create a test environment with shared Temporal
	env := NewTestEnvironment(t,
		WithMockDB(), // optimize to not run postgres if we don't need it for the test
		WithModule("cleaner", cleaner),
	)

	chTimeout := 30 * time.Second
	ch := make(chan string, 1)
	defer close(ch)
	env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, chTimeout))

	// add script
	if err := env.AddScript("workflow_control.star", `
# Simple test script for workflow controls
def boop():
    # signal for start
	channel.send("starting up")
    # wait indefinitely.
	channel.receive()

register_workflow(boop)
`); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Run the workflow
	workflowRun := env.RunWorkflow("workflow_control.star", "boop", nil)
	firstKey := fmt.Sprintf("%s/%s", workflowRun.GetID(), workflowRun.GetRunID())
	// wait for it to start. signaling too soon can make the test wonky
	<-ch
	// verify we can send more than one command
	env.Maestro.Client.SignalWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), scriptworkflow.ScriptWorkflowControlSignalName, scriptworkflow.ScriptWorkflowControlCommandNop)
	// signal the workflow to continue as new
	env.Maestro.Client.SignalWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), scriptworkflow.ScriptWorkflowControlSignalName, scriptworkflow.ScriptWorkflowControlCommandRestartWithLatest)

	// the workflow should be terminated.
	// don't follow runs here, we want to only look at the the initiating workflow.
	err := workflowRun.GetWithOptions(t.Context(), nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true})
	if !workflow.IsContinueAsNewError(err) {
		t.Fatalf("workflow did not continued as new: %v", err)
	}

	firstWfCleans := cleaner.wfcounts[firstKey]
	if firstWfCleans != 3 {
		t.Errorf("unexpected number of cleanup opportunities, %d, for first run", firstWfCleans)
	}

	// a new workflow is running now
	// let the workflow complete
	ch <- "proceed"
	// drain the channel so it doesn't block
	for len(ch) > 0 {
		<-ch
	}
	// verify the new workflow completes.
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	secondKey := fmt.Sprintf("%s/%s", workflowRun.GetID(), workflowRun.GetRunID())
	secondWfCleans := cleaner.wfcounts[secondKey]
	if secondWfCleans != 2 {
		t.Errorf("unexpected number of cleanup opportunities, %d, for second run", secondWfCleans)
	}
}

type testSessionCleaner struct {
	t        *testing.T
	wfcounts map[string]int
}

func (fn *testSessionCleaner) CleanupWorkflow(ctx workflow.Context) error {
	if ctx == nil {
		return errors.New("context is nil")
	}
	ctx.Done().Name()
	if fn.wfcounts == nil {
		fn.wfcounts = make(map[string]int)
	}
	info := workflow.GetInfo(ctx)
	key := fmt.Sprintf("%s/%s", info.WorkflowExecution.ID, info.WorkflowExecution.RunID)
	fn.wfcounts[key] += 1
	workflow.GetLogger(ctx).Debug("cleanup opportunity", "instance", fn.wfcounts[key], "key", key, "ctxname", ctx.Done().Name())
	fn.t.Logf("cleanup opportunity #%d for %s - logger: %v (%T)", fn.wfcounts[key], key, workflow.GetLogger(ctx), workflow.GetLogger(ctx))
	return nil
}

func (fn *testSessionCleaner) Doc() string {
	return "doc"
}

func (fn *testSessionCleaner) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return make(scriptrt.StarDict)
}

func TestScriptWorkflowGlobals(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ""),
		WithMockDB(), // optimize to not run postgres if we don't need it for the test
	)

	env.AddScript("validate_globals.star", `
def validate_globals(node_id, reason):
    """
    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
    Returns:
        string: the value of the global variable
    """
    print("Validating globals")
    for key, value in {"text": "value", "integer": 7, "list": [1, "two"], "dict": {"key": "value"}}.items():
        stored = globals.set(key, value)
        read = globals.get(key)
        testing.assert(value, stored)
        testing.assert(value, read)
        testing.assert(type(value), type(read))
    globals.set(node_id, reason)
    return globals.get(node_id)

register_workflow(validate_globals)
		`,
	)

	workflowRun := env.RunWorkflow("validate_globals.star", "validate_globals", map[string]any{
		"node_id": "test-node",
		"reason":  "testing globals",
	})

	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// Query the workflow to get the result of the main workflow
	tRes, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), fmt.Sprintf("%s:%s", "validate_globals", scriptrt.WorkFlowQueryName), nil)
	if err != nil {
		t.Fatalf("failed to query workflow result: %v", err)
	}

	var result string
	err = tRes.Get(&result)
	if err != nil {
		t.Fatalf("failed to get query result: %v", err)
	}

	if result != "testing globals" {
		t.Errorf("expected reason 'testing globals', got: %v", result)
	}
}

func TestScriptWorkflowGlobalsWithHandlers(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
	)

	t.Run("FailureHandler", func(t *testing.T) {
		t.Parallel()
		err := env.AddScript("globals_failure.star", `
def main_workflow(node_id, reason):
    """
    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
    Returns:
        string: the value of the global variable
    """
    print("Main workflow executing - setting globals")
    globals.set("main_node_id", node_id)
    globals.set("main_reason", reason)
    globals.set("main_status", "completed")

    # Intentionally fail to trigger on_failure handler
    fail("Intentional failure to test globals in on_failure handler")

def failure_handler(node_id, reason):
    """
    On_failure handler that should be able to access globals set in main workflow.

    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
    """
    print("Failure handler executing - reading globals")

    # Read globals set in main workflow and verify they are accessible
    main_node_id = globals.get("main_node_id")
    main_reason = globals.get("main_reason")
    main_status = globals.get("main_status")

    # Use testing.assert to validate that globals from main workflow are accessible
    testing.assert("test-failure-node", main_node_id)
    testing.assert("testing globals in failure handler", main_reason)
    testing.assert("completed", main_status)

    # Set new globals from failure handler
    globals.set("failure_node_id", node_id)
    globals.set("failure_reason", reason)
    globals.set("handler_called", "true")

    # Verify the failure handler can read its own globals
    testing.assert("test-failure-node", globals.get("failure_node_id"))
    testing.assert("testing globals in failure handler", globals.get("failure_reason"))
    testing.assert("true", globals.get("handler_called"))

    return "globals validation passed in failure handler"

register_workflow(main_workflow, on_failure=failure_handler)
		`)
		if err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("globals_failure.star", "main_workflow", map[string]any{
			"node_id": "test-failure-node",
			"reason":  "testing globals in failure handler",
		})

		err = workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("workflow failed: %v", err)
		}

		tRes, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), fmt.Sprintf("%s:%s", "failure_handler", scriptrt.WorkFlowQueryName), nil)
		if err != nil {
			t.Fatalf("failed to query workflow result: %v", err)
		}

		var result string
		err = tRes.Get(&result)
		if err != nil {
			t.Fatalf("failed to get query result: %v", err)
		}

		if result != "globals validation passed in failure handler" {
			t.Errorf("expected reason 'globals validation passed in failure handler', got: %v", result)
		}
	})

	t.Run("CancelHandler", func(t *testing.T) {
		t.Parallel()
		err := env.AddScript("globals_cancel.star", `
def main_workflow(node_id, reason):
    """
    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
    Returns:
        string: the value of the global variable
    """
    print("Main workflow executing - setting globals")
    globals.set("main_node_id", node_id)
    globals.set("main_reason", reason)
    globals.set("main_status", "completed")

    # sleep to allow the workflow to be cancelled
    sleep("30s")

    # this should not be printed if the workflow is cancelled
    print("main workflow completed")

def cancel_handler(node_id, reason):
    """
    On_cancel handler that should be able to access globals set in main workflow.

    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
    """
    print("Cancel handler executing - reading globals")

    # Read globals set in main workflow and verify they are accessible
    main_node_id = globals.get("main_node_id")
    main_reason = globals.get("main_reason")
    main_status = globals.get("main_status")

    # Use testing.assert to validate that globals from main workflow are accessible
    testing.assert("test-cancel-node", main_node_id)
    testing.assert("testing globals in cancel handler", main_reason)
    testing.assert("completed", main_status)

    # Set new globals from cancel handler
    globals.set("cancel_node_id", node_id)
    globals.set("cancel_reason", reason)
    globals.set("handler_called", "true")

    # Verify the cancel handler can read its own globals
    testing.assert("test-cancel-node", globals.get("cancel_node_id"))
    testing.assert("testing globals in cancel handler", globals.get("cancel_reason"))
    testing.assert("true", globals.get("handler_called"))

    return "globals validation passed in cancel handler"

register_workflow(main_workflow, on_cancel=cancel_handler)
		`)
		if err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("globals_cancel.star", "main_workflow", map[string]any{
			"node_id": "test-cancel-node",
			"reason":  "testing globals in cancel handler",
		})

		// Wait a bit to ensure workflow has started and set globals
		time.Sleep(2 * time.Second)

		// Cancel the workflow
		err = env.TemporalService.GetClient().CancelWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID())
		if err != nil {
			t.Fatalf("failed to cancel workflow: %v", err)
		}

		// Wait for cancellation to complete (up to 10 seconds)
		ctx := context.Background()
		start := time.Now()
		var execution *workflowservice.DescribeWorkflowExecutionResponse

		for time.Since(start) < 10*time.Second {
			execution, err = env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			if err != nil {
				t.Fatalf("Failed to describe workflow execution: %v", err)
			}

			if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}

		if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("Expected workflow to be cancelled, but status is: %v", execution.WorkflowExecutionInfo.Status)
		}

		tRes, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), fmt.Sprintf("%s:%s", "cancel_handler", scriptrt.WorkFlowQueryName), nil)
		if err != nil {
			t.Fatalf("failed to query workflow result: %v", err)
		}

		var result string
		err = tRes.Get(&result)
		if err != nil {
			t.Fatalf("failed to get query result: %v", err)
		}

		if result != "globals validation passed in cancel handler" {
			t.Errorf("expected reason 'globals validation passed in cancel handler', got: %v", result)
		}
	})
}

func TestCancelWorkflowViaHTTPEndpoint(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
	)

	env.AddScript("cancel_via_http.star", `
def main_workflow():
    """
    Simple workflow that sleeps to allow cancellation via HTTP endpoint
    """
    print("Main workflow executing")
    sleep("30s")
    print("This should not be printed if cancelled")

def cancel_handler():
    """
    On_cancel handler to verify cleanup runs
    """
    print("Cancel handler executing - cleanup running!")
    return "cleanup completed"

register_workflow(main_workflow, on_cancel=cancel_handler)
	`)

	// Start the workflow
	workflowRun := env.RunWorkflow("cancel_via_http.star", "main_workflow", map[string]any{})

	// Wait for workflow to start
	time.Sleep(2 * time.Second)

	t.Logf("Cancelling workflow %s via HTTP endpoint", workflowRun.GetID())

	// Call the new cancel endpoint with multipart/form-data
	cancelURL := fmt.Sprintf("%s/api/v1/workflow/cancel", env.ServerURL)

	var requestBody bytes.Buffer
	writer := multipart.NewWriter(&requestBody)
	_ = writer.WriteField("workflow_id", workflowRun.GetID())
	_ = writer.WriteField("reason", "integration test via HTTP")
	writer.Close()

	resp, err := http.Post(
		cancelURL,
		writer.FormDataContentType(),
		&requestBody,
	)
	if err != nil {
		t.Fatalf("Failed to call cancel endpoint: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("Expected status 200, got %d: %s", resp.StatusCode, string(body))
	}

	// Verify response JSON
	var cancelResp map[string]string
	if decodeErr := json.NewDecoder(resp.Body).Decode(&cancelResp); decodeErr != nil {
		t.Fatalf("Failed to decode response: %v", decodeErr)
	}

	if cancelResp["status"] != "cancelled" {
		t.Errorf("Expected status 'cancelled', got %s", cancelResp["status"])
	}

	if cancelResp["workflow_id"] != workflowRun.GetID() {
		t.Errorf("Expected workflow_id '%s', got '%s'", workflowRun.GetID(), cancelResp["workflow_id"])
	}

	if cancelResp["run_id"] != workflowRun.GetRunID() {
		t.Errorf("Expected run_id %q, got %q", workflowRun.GetRunID(), cancelResp["run_id"])
	}

	// Wait for cancellation to complete
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var execution *workflowservice.DescribeWorkflowExecutionResponse
	for {
		execution, err = env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
		if err != nil {
			t.Fatalf("Failed to describe workflow: %v", err)
		}

		if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			break
		}

		select {
		case <-ctx.Done():
			t.Fatal("Workflow did not cancel within timeout")
		default:
			time.Sleep(500 * time.Millisecond)
		}
	}

	// Verify workflow status is CANCELED (not FAILED!)
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
		t.Errorf("Expected CANCELED status, got: %v", execution.WorkflowExecutionInfo.Status)
	} else {
		t.Logf("Workflow successfully cancelled with status: %v", execution.WorkflowExecutionInfo.Status)
	}

	// Verify on_cancel handler ran
	tRes, err := env.TemporalService.GetClient().QueryWorkflow(
		t.Context(),
		workflowRun.GetID(),
		workflowRun.GetRunID(),
		fmt.Sprintf("%s:%s", "cancel_handler", scriptrt.WorkFlowQueryName),
		nil,
	)
	if err != nil {
		t.Fatalf("Failed to query cancel handler result: %v", err)
	}

	var result string
	if err := tRes.Get(&result); err != nil {
		t.Fatalf("Failed to get result: %v", err)
	}

	if result != "cleanup completed" {
		t.Errorf("Expected 'cleanup completed', got: %v", result)
	}

	t.Logf("on_cancel handler executed successfully!")
}

func TestCancelWorkflowDuringSleep(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
	)

	env.AddScript("cancel_via_http_sleep_propagate.star", `
def main_workflow():
    """Sleeps long enough for HTTP cancel during workflow.Sleep."""
    print("Main workflow executing")
    sleep("30s")
    print("This should not be printed if cancelled")

def cancel_handler():
    print("Cancel handler executing - cleanup running!")
    return "cleanup completed"

register_workflow(main_workflow, on_cancel=cancel_handler)
`)

	workflowRun := env.RunWorkflow("cancel_via_http_sleep_propagate.star", "main_workflow", map[string]any{})
	time.Sleep(2 * time.Second)

	cancelURL := fmt.Sprintf("%s/api/v1/workflow/cancel", env.ServerURL)
	var requestBody bytes.Buffer
	writer := multipart.NewWriter(&requestBody)
	_ = writer.WriteField("workflow_id", workflowRun.GetID())
	_ = writer.WriteField("reason", "integration test sleep cancel propagation")
	writer.Close()

	resp, err := http.Post(cancelURL, writer.FormDataContentType(), &requestBody)
	if err != nil {
		t.Fatalf("Failed to call cancel endpoint: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("Expected status 200, got %d: %s", resp.StatusCode, string(body))
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()

	var execution *workflowservice.DescribeWorkflowExecutionResponse
	for {
		execution, err = env.TemporalService.GetClient().DescribeWorkflowExecution(waitCtx, workflowRun.GetID(), workflowRun.GetRunID())
		if err != nil {
			t.Fatalf("Failed to describe workflow: %v", err)
		}

		if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			break
		}

		select {
		case <-waitCtx.Done():
			t.Fatal("Workflow did not leave RUNNING within timeout")
		default:
			time.Sleep(500 * time.Millisecond)
		}
	}

	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
		t.Errorf("Expected CANCELED status, got: %v", execution.WorkflowExecutionInfo.Status)
	} else {
		t.Logf("Workflow successfully cancelled with status: %v", execution.WorkflowExecutionInfo.Status)
	}

	analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
		t.Context(),
		env.TemporalService.GetClient(),
		sdlog.NewStructuredLogger(env.logger),
		env.Runtime,
		workflowRun.GetID(),
		workflowRun.GetRunID(),
	)
	if analysisLog != nil {
		t.Cleanup(func() {
			if err := analysisLog.Close(); err != nil {
				t.Errorf("close analysis log: %v", err)
			}
		})
	}
	if analysisErr != nil {
		t.Fatalf("ReplayAndAnalyze failed: %v", analysisErr)
	}
	if analysisLog == nil {
		t.Fatal("analysisLog should not be nil")
	}

	calls, callsErr := analysisLog.FunctionCalls()
	if callsErr != nil {
		t.Fatalf("FunctionCalls failed: %v", callsErr)
	}
	mainCall := mustFindWorkflowFunctionCall(t, calls, "main_workflow")
	if mainCall.Error == nil {
		t.Fatal("expected main_workflow to record an error when sleep returns workflow cancellation error; got nil (sleep may still be ignoring workflow.Sleep error)")
	}
	errMsg := strings.ToLower(mainCall.Error.Error)
	if !strings.Contains(errMsg, "cancel") {
		t.Fatalf("expected main_workflow analysis error to mention cancellation, got %q", mainCall.Error.Error)
	} else {
		t.Logf("main_workflow analysis error mentions cancellation: %q. workflow cancellation error propagated to main_workflow confirmed.", mainCall.Error.Error)
	}
}

func mustFindWorkflowFunctionCall(t *testing.T, calls []scriptworkflow.FunctionCall, name string) scriptworkflow.FunctionCall {
	t.Helper()
	for _, call := range calls {
		if call.FunctionName == name {
			return call
		}
	}
	t.Fatalf("could not find function call with name %q", name)
	return scriptworkflow.FunctionCall{}
}

func TestStarlarkLoad(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
	)

	t.Run("DirectDeps", func(t *testing.T) {
		t.Parallel()
		applied, errs, err := env.AddScriptsBatch(map[string]string{
			"helper.star": `
GREETING = "hello from helper"

def add(a, b):
    """Add two numbers.

    Args:
        a: int, first number
        b: int, second number

    Returns:
        int: the sum
    """
    return a + b
`,
			"load_test.star": `
load("helper.star", "add", "GREETING")

def main():
    """Workflow that uses loaded symbols.

    Returns:
        string: result message
    """
    result = add(10, 20)
    testing.assert(30, result)
    testing.assert("hello from helper", GREETING)
    print("load() test passed: " + str(result))

register_workflow(main)
`,
		})
		if err != nil {
			t.Fatalf("batch upload failed: %v (applied=%v, errors=%v)", err, applied, errs)
		}
		if len(applied) != 2 {
			t.Fatalf("expected 2 scripts applied, got %d (applied=%v, errors=%v)", len(applied), applied, errs)
		}

		workflowRun := env.RunWorkflow("load_test.star", "main", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("workflow using load() failed: %v", err)
		}
	})

	t.Run("TransitiveDeps", func(t *testing.T) {
		t.Parallel()
		applied, errs, err := env.AddScriptsBatch(map[string]string{
			"base.star": `
BASE_VALUE = 100
`,
			"mid.star": `
load("base.star", "BASE_VALUE")

MID_VALUE = BASE_VALUE + 50
`,
			"transitive_test.star": `
load("mid.star", "MID_VALUE")

def main():
    """Workflow that uses transitively loaded value.

    Returns:
        string: result
    """
    testing.assert(150, MID_VALUE)
    print("transitive load() test passed: " + str(MID_VALUE))

register_workflow(main)
`,
		})
		if err != nil {
			t.Fatalf("batch upload failed: %v (applied=%v, errors=%v)", err, applied, errs)
		}
		if len(applied) != 3 {
			t.Fatalf("expected 3 scripts applied, got %d (applied=%v, errors=%v)", len(applied), applied, errs)
		}

		workflowRun := env.RunWorkflow("transitive_test.star", "main", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("workflow using transitive load() failed: %v", err)
		}
	})
}

func TestCancelHostWorkflows(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	longRunning := `
def target_workflow():
    print("target started")
    patterns.wait("target hold", patterns.timeout("5m"))
    print("should not print if cancelled")

def cancel_handler():
    return "cancelled cleanly"

register_workflow(target_workflow, on_cancel=cancel_handler)
`
	for _, name := range []string{"cancel_host_target_a.star", "cancel_host_target_b.star"} {
		if err := env.AddScript(name, longRunning); err != nil {
			t.Fatalf("add %s: %v", name, err)
		}
	}
	callerScript := `
def canceller_workflow(hostname, script_name):
    """
    Args:
        hostname: string, the host whose workflows should be cancelled
        script_name: string, script_name filter (empty string for all)
    Returns:
        list: list of cancelled workflow IDs
    """
    return temporal.cancel_host_workflows(hostname, script_name = script_name)

register_workflow(canceller_workflow)
`
	if err := env.AddScript("cancel_host_caller.star", callerScript); err != nil {
		t.Fatalf("add caller: %v", err)
	}

	tenantA := env.CreateTestTenant("cancel-host-workflows-a")
	tenantB := env.CreateTestTenant("cancel-host-workflows-b")
	withTenant := func(ctx context.Context, tenantUUID, tenantID string) context.Context {
		ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)
		return tenantcontext.WithTenantIDInContext(ctx, tenantID)
	}
	for _, name := range []string{"cancel_host_target_a.star", "cancel_host_target_b.star"} {
		if err := env.AddScriptWithTenant(name, longRunning, tenantA.String()); err != nil {
			t.Fatalf("add tenant A %s: %v", name, err)
		}
		if err := env.AddScriptWithTenant(name, longRunning, tenantB.String()); err != nil {
			t.Fatalf("add tenant B %s: %v", name, err)
		}
	}
	if err := env.AddScriptWithTenant("cancel_host_caller.star", callerScript, tenantA.String()); err != nil {
		t.Fatalf("add tenant A caller: %v", err)
	}

	startTarget := func(t *testing.T, ctx context.Context, script, host string) client.WorkflowRun {
		run, err := env.Maestro.ExecuteWorkflow(ctx, core.WorkflowExecutionRequest{
			TaskQueue:    core.ScriptWorkflowName,
			ScriptName:   script,
			WorkflowName: "target_workflow",
			WorkflowID:   fmt.Sprintf("target-%s-%s-%d", script, host, time.Now().UnixNano()),
			Args:         map[string]any{},
			Options:      []core.ExecuteWorkflowOption{core.WithHostname(host)},
		})
		if err != nil {
			t.Fatalf("start %s for %s: %v", script, host, err)
		}
		return run
	}
	callCancel := func(t *testing.T, host, scriptName string, opts ...RunWorkflowOption) []string {
		run := env.RunWorkflow("cancel_host_caller.star", "canceller_workflow", map[string]any{
			"hostname":    host,
			"script_name": scriptName,
		}, opts...)
		// Wait for the canceller workflow to complete.
		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatalf("canceller (host=%s, script=%s): %v", host, scriptName, err)
		}
		tRes, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(),
			run.GetID(), run.GetRunID(),
			fmt.Sprintf("%s:%s", "canceller_workflow", scriptrt.WorkFlowQueryName), nil)
		if err != nil {
			t.Fatalf("query canceller result (host=%s, script=%s): %v", host, scriptName, err)
		}
		var ids []string
		if err := tRes.Get(&ids); err != nil {
			t.Fatalf("decode canceller result (host=%s, script=%s): %v", host, scriptName, err)
		}
		return ids
	}
	statusOf := func(t *testing.T, run client.WorkflowRun) enums.WorkflowExecutionStatus {
		desc, err := env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), run.GetID(), run.GetRunID())
		if err != nil {
			t.Fatalf("describe: %v", err)
		}
		return desc.WorkflowExecutionInfo.Status
	}
	// waitVisible polls the visibility index until at least <count> running
	// workflows for <host> are queryable. Avoids time.Sleep for index lag.
	waitVisible := func(t *testing.T, host string, count int) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		query := fmt.Sprintf("Hostname = '%s' AND ExecutionStatus = %d", host, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
		for {
			resp, err := env.TemporalService.GetClient().ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Query:    query,
				PageSize: 100,
			})
			if err == nil && len(resp.Executions) >= count {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("waitVisible(host=%q, count=%d): timed out", host, count)
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}

	t.Run("NoMatchReturnsZero", func(t *testing.T) {
		if ids := callCancel(t, "ghost-host", ""); len(ids) != 0 {
			t.Errorf("got %d cancelled (%v), want 0", len(ids), ids)
		}
	})

	t.Run("CancelsMatchingHostAndRunsOnCancel", func(t *testing.T) {
		target := startTarget(t, withTenant(t.Context(), tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID), "cancel_host_target_a.star", "host-1")
		waitVisible(t, "host-1", 1)
		ids := callCancel(t, "host-1", "")
		if len(ids) != 1 {
			t.Errorf("got %d cancelled (%v), want 1", len(ids), ids)
		} else if ids[0] != target.GetID() {
			t.Errorf("got cancelled id %q, want %q", ids[0], target.GetID())
		}
		if got := statusOf(t, target); got != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("target status: got %v, want CANCELED", got)
		}
		tRes, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), target.GetID(), target.GetRunID(),
			fmt.Sprintf("%s:%s", "cancel_handler", scriptrt.WorkFlowQueryName), nil)
		if err != nil {
			t.Fatalf("query cancel_handler: %v", err)
		}
		var result string
		if getErr := tRes.Get(&result); getErr != nil {
			t.Fatalf("get cancel_handler result: %v", getErr)
		}
		if result != "cancelled cleanly" {
			t.Errorf("on_cancel result: got %q, want %q", result, "cancelled cleanly")
		}
	})

	t.Run("ScriptNameFilterOnlyCancelsMatchingScript", func(t *testing.T) {
		defaultTenantCtx := withTenant(t.Context(), tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID)
		targetA := startTarget(t, defaultTenantCtx, "cancel_host_target_a.star", "host-2")
		targetB := startTarget(t, defaultTenantCtx, "cancel_host_target_b.star", "host-2")
		waitVisible(t, "host-2", 2)
		ids := callCancel(t, "host-2", "cancel_host_target_a.star")
		if len(ids) != 1 {
			t.Errorf("got %d cancelled (%v), want 1", len(ids), ids)
		} else if ids[0] != targetA.GetID() {
			t.Errorf("got cancelled id %q, want %q (target_a)", ids[0], targetA.GetID())
		}
		if got := statusOf(t, targetA); got != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("target_a status: got %v, want CANCELED", got)
		}
		if got := statusOf(t, targetB); got != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Errorf("target_b status: got %v, want RUNNING (filter should have skipped it)", got)
		}
	})

	t.Run("NonDefaultTenantOnlyCancelsCurrentTenant", func(t *testing.T) {
		ctxA := withTenant(t.Context(), tenantA.String(), "cancel-host-workflows-a")
		ctxB := withTenant(t.Context(), tenantB.String(), "cancel-host-workflows-b")
		targetA := startTarget(t, ctxA, "cancel_host_target_a.star", "host-tenant")
		targetB := startTarget(t, ctxB, "cancel_host_target_a.star", "host-tenant")
		waitVisible(t, "host-tenant", 2)

		ids := callCancel(t, "host-tenant", "", WithTenantUUID(tenantA.String()))
		if len(ids) != 1 {
			t.Errorf("got %d cancelled (%v), want 1", len(ids), ids)
		} else if ids[0] != targetA.GetID() {
			t.Errorf("got cancelled id %q, want %q (tenant A)", ids[0], targetA.GetID())
		}
		if got := statusOf(t, targetA); got != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("tenant A target status: got %v, want CANCELED", got)
		}
		if got := statusOf(t, targetB); got != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Errorf("tenant B target status: got %v, want RUNNING", got)
		}
	})

	t.Run("DefaultTenantDoesNotCancelNonDefaultTenant", func(t *testing.T) {
		ctxB := withTenant(t.Context(), tenantB.String(), "cancel-host-workflows-b")
		defaultTenantCtx := withTenant(t.Context(), tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID)
		defaultTarget := startTarget(t, defaultTenantCtx, "cancel_host_target_a.star", "host-default")
		tenantTarget := startTarget(t, ctxB, "cancel_host_target_a.star", "host-default")
		waitVisible(t, "host-default", 2)

		ids := callCancel(t, "host-default", "")
		if len(ids) != 1 {
			t.Errorf("got %d cancelled (%v), want 1", len(ids), ids)
		} else if ids[0] != defaultTarget.GetID() {
			t.Errorf("got cancelled id %q, want %q (default tenant)", ids[0], defaultTarget.GetID())
		}
		if got := statusOf(t, defaultTarget); got != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("default target status: got %v, want CANCELED", got)
		}
		if got := statusOf(t, tenantTarget); got != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Errorf("non-default target status: got %v, want RUNNING", got)
		}
	})
}
