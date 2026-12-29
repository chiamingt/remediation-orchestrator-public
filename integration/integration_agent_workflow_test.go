// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/llmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	mcsrender "github.com/dsx-ai-factory/remediation-orchestrator/mcs/render"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/agent"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/registryhelper"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
)

// agentRunbooksConfig defines config(), the cluster config agent tools pass to
// the real runbooks module: healthcheck validation, the MCS control node for
// out-of-band power, and waits short enough for a test.
var agentRunbooksConfig = fmt.Sprintf(`
def config():
	return runbooks.cluster_config(
		"",
		feature_flags = ["healthcheck"],
		gpus_per_node = "8",
		bmc_network = "bmc",
		bmc_route = %q,
		bmc_redfish_user = "admin",
		control_hostnames = [%q],
		bmc_recovery_wait = "1s",
		bmc_operation_wait = "1s",
		reboot_poll_interval = "1s",
		reboot_poll_count = 3,
	)
`, mcsrender.BMCRoute, simcore.ControlNode)

// gpuPowerCycleScenario is the GPU fault of gpuResetScenario, cleared by a
// chassis power cycle instead of a GPU reset.
func gpuPowerCycleScenario() *mcs.Scenario {
	scenario := gpuResetScenario(mcs.OutcomeModeFixedSuccess)
	scenario.ID = "gpu-xid-149-power-cycle"
	scenario.Actions[0].Name = "power cycle"
	scenario.Actions[0].Kind = mcs.ActionPowerOn
	scenario.Actions[0].To = "post_power_cycle"
	scenario.Actions[0].RecordAttempt = "power_cycle"
	return scenario
}

func liveLLMConfig(t *testing.T) string {
	t.Helper()
	apiKey := os.Getenv("LLM_API_KEY")
	baseURL := os.Getenv("LLM_BASE_URL")
	if apiKey == "" || baseURL == "" {
		t.Skip("LLM_API_KEY and LLM_BASE_URL must be set")
	}
	return fmt.Sprintf("api_key = %q\nbase_url = %q\ndefault_model = \"gpt-4.1\"\n", apiKey, baseURL)
}

func TestAgentWorkflow_SuccessfulChoice(t *testing.T) {
	llmConfig := liveLLMConfig(t)

	log := slogt.New(t)
	log.Info("Starting agent workflow TestAgentWorkflow_SuccessfulChoice integration test")

	scriptName := "agent_success_test.star"
	script := agentRunbooksConfig + `
def validate_host_present():
	'''Validate host is reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))

def main_fn():
	"""Test agent workflow with successful choice outcome.

	Returns:
	    any: workflow result.
	"""
	
	tools = [validate_host_present]
	
	problem_prompt = """A server node needs diagnosis. The system monitoring shows:
	- CPU usage: 25%
	- Memory usage: 40% 
	- Disk usage: 60%
	- Network connectivity: OK
	- All services: Running
	
	Please analyze and recommend action using the available tool, then make a final choice."""
	
	choices = {
		"PRODUCTION": "Return node to production - everything looks good",
		"REPAIR": "Send node for repair - hardware issues detected",
		"HELP": "Escalate to human operator - need further investigation"
	}
	
	tool_params = {"runbooks": {"cluster_config": config()}, "node": {"id": "gpu-node-01"}}
	
	# Execute the agent workflow
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	print("=== AGENT DECISION ===")
	print("Choice: " + result.choice)
	print("Reasoning: " + result.description)
	print("=====================")

	# Assertions: ensure a choice and description were returned
	has_choice = False
	if result.choice != "":
		has_choice = True
	testing.assert(True, has_choice)

	has_desc = False
	if result.description != "":
		has_desc = True
	testing.assert(True, has_desc)
	
	return result

register_workflow(main_fn)
`

	env, _ := newMCSRunbooksTestEnvironment(t, nil,
		WithScript(scriptName, script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("history", ""),
		WithModuleConfig("llm", llmConfig),
		WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
		WithModuleConfig("signalstore", ""),
	)

	// Run the workflow
	wfRun := env.RunWorkflow(scriptName, "main_fn", nil)

	var result interface{}
	err := wfRun.Get(t.Context(), &result)
	if err != nil {
		t.Fatalf("Agent workflow failed: %v", err)
	}

	// Debug the workflow execution
	env.DebugWorkflow(wfRun)

	log.Info("Agent workflow completed successfully", "result", result)
}

func TestAgentStarlarkGeneration(t *testing.T) {
	llmConfig := liveLLMConfig(t)

	log := slogt.New(t)
	log.Info("Starting workflow summary integration test")

	scriptName := "test.star"
	script := `

def main_fn():
	"""Main workflow function that orchestrates the processing."""
	result = agent.generate_starlark("Generate a script that will test converting a string to lowercase, and then encoding it in json")
	print(result)

register_workflow(main_fn)
`

	// Create a test environment with all simulators
	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("testing", `
register_memory_file_source = true
register_disk_file_source = true
`),
		WithModuleConfig("history", ""),
		WithModuleConfig("llm", llmConfig),
		WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
		WithModuleConfig("signalstore", ""))

	// Run the workflow
	wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
	err := wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("couldn't get workflow run: %v", err)
	}

	// Debug the workflow to see the analysis
	env.DebugWorkflow(wfRun)
}

func TestAgentWorkflow_RealLLMWithSimulatedCluster(t *testing.T) {
	llmConfig := liveLLMConfig(t)

	log := slogt.New(t)
	log.Info("Starting agent workflow with real LLM and a simulated cluster")

	t.Run("diagnose_gpu_memory_issue", func(t *testing.T) {
		// Define tools that run the real runbooks against the simulated node

		// Tool 1: Validate host is present and reachable
		validateHostSource := `
def validate_host():
	'''Validate host is present and reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))
`

		diagnoseHardwareSource := `
def diagnose_hardware():
	'''Run comprehensive node validation for hardware issues'''
	return runbooks.single_node_validation(param("runbooks", "cluster_config"), param("node", "id"))
`

		// Tool 3: Check GPU temperature history
		checkGpuTempSource := `
def check_gpu_temperature():
	'''Check GPU temperature history for thermal issues'''
	return runbooks.triage_gpu_temp_history(param("runbooks", "cluster_config"), param("node", "id"))
`

		// Tool 4: Power cycle the node
		powerCycleSource := `
def power_cycle():
	'''Power cycle the node to reset GPU state'''
	return runbooks.power_cycle_node(param("runbooks", "cluster_config"), param("node", "id"))
`

		scriptName := "agent_real_llm_gpu_diagnosis.star"
		script := agentRunbooksConfig + fmt.Sprintf(`
VALIDATE_HOST = """%s"""
DIAGNOSE_HARDWARE = """%s"""
CHECK_GPU_TEMP = """%s"""
POWER_CYCLE = """%s"""

def main_fn():
	"""Test with real LLM to diagnose GPU memory issues.

	Returns:
	    any: workflow result.
	"""
	
	tools = [
		{"tool": "validate_host", "source": VALIDATE_HOST},
		{"tool": "diagnose_hardware", "source": DIAGNOSE_HARDWARE},
		{"tool": "check_gpu_temperature", "source": CHECK_GPU_TEMP},
		{"tool": "power_cycle", "source": POWER_CYCLE}
	]
	
	# Complex problem that should require multiple diagnostic steps
	problem_prompt = """A GPU server node is experiencing memory-related issues. Users report:
	- CUDA out of memory errors occurring intermittently
	- GPU utilization shows spikes to 100%% then drops
	- Some processes are getting killed unexpectedly
	- The issue started after a recent ML workload deployment
	
	Please diagnose the issue systematically:
	1. First validate the host is reachable
	2. Run comprehensive hardware validation
	3. Check GPU temperature history for thermal problems
	4. If needed, power cycle the node to reset GPU state
	5. Run comprehensive hardware validation after any fixes
	
	Based on your comprehensive diagnosis, determine if the node can safely return to production, needs hardware repair, or requires escalation."""
	
	choices = {
		"PRODUCTION": "GPU issues resolved - node can safely return to production",
		"REPAIR": "Hardware GPU failure detected - needs physical replacement",
		"HELP": "Complex GPU issue - escalate to specialized GPU team"
	}
	
	tool_params = {
		"runbooks": {"cluster_config": config()},
		"node": {"id": "gpu-node-01"}
	}
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	print("=== GPU DIAGNOSIS RESULT ===")
	print("Choice: " + result.choice)
	print("Reasoning: " + result.description)
	print("Iterations taken: " + str(result.iterations_to_choice))
	print("Errors encountered: " + str(result.total_errors))
	print("=============================")
	
	# Assertions - we expect the LLM to take multiple steps
	# Check that a valid choice was made
	valid_choice = result.choice in ["PRODUCTION", "REPAIR", "HELP"]
	testing.assert(valid_choice, True)
	
	# Should take at least 3 iterations for proper diagnosis
	sufficient_iterations = result.iterations_to_choice >= 3
	testing.assert(sufficient_iterations, True)
	
	# Should not hit max iterations
	testing.assert(result.max_iterations_reached, False)
	
	# Description should be meaningful
	has_description = len(result.description) > 10
	testing.assert(has_description, True)
	
	return result

register_workflow(main_fn)
`, validateHostSource, diagnoseHardwareSource, checkGpuTempSource,
			powerCycleSource)

		env, _ := newMCSRunbooksTestEnvironment(t, gpuPowerCycleScenario(),
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmConfig),
			WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		// Run the workflow
		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)

		var result interface{}
		err := wfRun.Get(t.Context(), &result)
		if err != nil {
			t.Fatalf("Agent workflow failed: %v", err)
		}

		// Debug the workflow execution
		env.DebugWorkflow(wfRun)

		log.Info("GPU diagnosis test completed", "result", result)
	})
}

func TestAgentWorkflow_ComprehensiveWithSimulator(t *testing.T) {
	log := slogt.New(t)
	log.Info("Starting comprehensive agent workflow test with simulator")

	t.Run("successful_production_choice", func(t *testing.T) {
		// Simulate agent checking multiple systems before deciding node is healthy
		responses := []string{
			"I'll start by validating if the host is present and reachable.\n\n```starlark\nvalidate_host_present()\n```",
			"Good, the host is reachable. Now let me run comprehensive single node validation.\n\n```starlark\nsingle_node_validation()\n```",
			"All systems are functioning normally. The node can safely return to production.\n\n```starlark\nchoose(\"PRODUCTION\", \"All diagnostics passed - host reachable, GPU healthy, validation successful\")\n```",
		}

		llmSim, err := llmsim.NewLLMSimulator(responses)
		if err != nil {
			t.Fatalf("Failed to create LLM simulator: %v", err)
		}

		_, err = llmSim.Start(t)
		if err != nil {
			t.Fatalf("Failed to start LLM simulator: %v", err)
		}
		defer llmSim.Stop()

		scriptName := "agent_comprehensive_production.star"
		script := agentRunbooksConfig + `
def validate_host_present():
	'''Validate host is reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))

def single_node_validation():
	'''Run comprehensive node validation'''
	result = runbooks.single_node_validation(param("runbooks", "cluster_config"), param("node", "id"))
	if not result.success:
		fail("validation failed on the healthy node")
	return result

def main_fn():
	"""Comprehensive test with multiple diagnostic tools leading to PRODUCTION choice.

	Returns:
	    any: workflow result.
	"""
	
	tools = [
		validate_host_present,
		single_node_validation
	]
	
	problem_prompt = """A server node 'gpu-node-01' in cluster 'simulated-cluster' needs comprehensive diagnosis.
	Recent alerts show:
	- GPU temperature warnings (resolved)
	- System instability reports (now cleared)
	
	Please perform thorough diagnostics including GPU health checks and determine the appropriate action."""
	
	choices = {
		"PRODUCTION": "Return node to production - all systems healthy",
		"REPAIR": "Send node for repair - hardware issues detected",
		"HELP": "Escalate to human operator - need further investigation"
	}
	
	tool_params = {"runbooks": {"cluster_config": config()}, "node": {"id": "gpu-node-01"}}
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	print("=== COMPREHENSIVE TEST RESULT ===")
	print("Choice: " + result.choice)
	print("Reasoning: " + result.description)
	print("Iterations: " + str(result.iterations_to_choice))
	print("Errors: " + str(result.total_errors))
	print("================================")
	
	# Assertions
	testing.assert(result.choice, "PRODUCTION")
	testing.assert(result.max_iterations_reached, False)
	testing.assert(result.iterations_to_choice, 3)  # Should take 3 iterations
	testing.assert(result.total_errors, 0)  # No errors expected
	
	# Verify description contains key information
	has_diagnostics = "diagnostic" in result.description.lower() or "gpu" in result.description.lower()
	testing.assert(has_diagnostics, True)
	
	return result

register_workflow(main_fn)
`

		env, _ := newMCSRunbooksTestEnvironment(t, nil,
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmSim.GetModuleConfig()),
			WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
		var result interface{}
		err = wfRun.Get(t.Context(), &result)
		if err != nil {
			t.Fatalf("Agent workflow failed: %v", err)
		}

		env.DebugWorkflow(wfRun)

		if llmSim.GetCallCount() != 3 {
			t.Errorf("Expected LLM to be called 3 times, got %d", llmSim.GetCallCount())
		}

		log.Info("Comprehensive PRODUCTION test completed successfully", "result", result)
	})

	t.Run("repair_choice_with_failures", func(t *testing.T) {
		// Simulate agent finding GPU issues that require repair
		responses := []string{
			"Let me start by checking if the host is reachable.\n\n```starlark\nvalidate_host_present()\n```",
			"Host is reachable. Now running comprehensive node validation.\n\n```starlark\nsingle_node_validation()\n```",
			"GPU triage failed! This indicates hardware issues requiring repair.\n\n```starlark\nchoose(\"REPAIR\", \"Critical GPU hardware failure detected - requires repair\")\n```",
		}

		llmSim, err := llmsim.NewLLMSimulator(responses)
		if err != nil {
			t.Fatalf("Failed to create LLM simulator: %v", err)
		}

		_, err = llmSim.Start(t)
		if err != nil {
			t.Fatalf("Failed to start LLM simulator: %v", err)
		}
		defer llmSim.Stop()

		scriptName := "agent_repair_choice.star"
		script := agentRunbooksConfig + `
def validate_host_present():
	'''Validate host is reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))

def single_node_validation():
	'''Run comprehensive node validation'''
	result = runbooks.single_node_validation(param("runbooks", "cluster_config"), param("node", "id"))
	if result.success:
		fail("validation passed on the faulted node")
	return result

def main_fn():
	"""Test scenario where GPU failures lead to REPAIR choice.

	Returns:
	    any: workflow result.
	"""
	
	tools = [
		validate_host_present,
		single_node_validation
	]
	
	problem_prompt = """Node experiencing critical issues:
	- GPU errors reported
	- System instability
	
	Diagnose and determine action."""
	
	choices = {
		"PRODUCTION": "Return to production",
		"REPAIR": "Send for hardware repair",
		"HELP": "Escalate to operator"
	}
	
	tool_params = {"runbooks": {"cluster_config": config()}, "node": {"id": "gpu-node-01"}}
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	testing.assert(result.choice, "REPAIR")
	has_hardware_mention = "gpu" in result.description.lower() or "hardware" in result.description.lower()
	testing.assert(has_hardware_mention, True)
	testing.assert(result.iterations_to_choice, 3)
	testing.assert(result.total_errors, 0)
	
	return result

register_workflow(main_fn)
`

		env, _ := newMCSRunbooksTestEnvironment(t, gpuResetScenario(mcs.OutcomeModeFixedFailure),
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmSim.GetModuleConfig()),
			WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
		err = wfRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Agent workflow failed: %v", err)
		}

		env.DebugWorkflow(wfRun)

		log.Info("REPAIR choice test completed successfully")
	})

	t.Run("help_choice_with_ambiguous_results", func(t *testing.T) {
		// Simulate agent getting conflicting or ambiguous results
		responses := []string{
			"Starting diagnosis by checking host availability.\n\n```starlark\nvalidate_host_present()\n```",
			"Host is reachable but response was slow. Let me check again.\n\n```starlark\nvalidate_host_present()\n```",
			"Host validation succeeded this time but with different response time. Checking once more.\n\n```starlark\nvalidate_host_present()\n```",
			"Results are inconsistent. The host validation is giving varying results which requires human investigation.\n\n```starlark\nchoose(\"HELP\", \"Ambiguous validation results - inconsistent host response times require human analysis\")\n```",
		}

		llmSim, err := llmsim.NewLLMSimulator(responses)
		if err != nil {
			t.Fatalf("Failed to create LLM simulator: %v", err)
		}

		_, err = llmSim.Start(t)
		if err != nil {
			t.Fatalf("Failed to start LLM simulator: %v", err)
		}
		defer llmSim.Stop()

		scriptName := "agent_help_choice.star"
		script := agentRunbooksConfig + `
def validate_host_present():
	'''Validate host is reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))

def main_fn():
	"""Test scenario with ambiguous results leading to HELP choice.

	Returns:
	    any: workflow result.
	"""
	
	tools = [validate_host_present]
	
	problem_prompt = """Node showing inconsistent behavior:
	- Sometimes responsive, sometimes not
	- No clear pattern identified
	
	Investigate and recommend action."""
	
	choices = {
		"PRODUCTION": "Return to production",
		"REPAIR": "Send for repair",
		"HELP": "Escalate for human investigation"
	}
	
	tool_params = {"runbooks": {"cluster_config": config()}, "node": {"id": "gpu-node-01"}}
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	testing.assert(result.choice, "HELP")
	has_ambiguous_mention = "ambiguous" in result.description.lower() or "human" in result.description.lower()
	testing.assert(has_ambiguous_mention, True)
	testing.assert(result.total_errors, 0)
	
	return result

register_workflow(main_fn)
`

		env, _ := newMCSRunbooksTestEnvironment(t, nil,
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmSim.GetModuleConfig()),
			WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
		err = wfRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Agent workflow failed: %v", err)
		}

		env.DebugWorkflow(wfRun)

		log.Info("HELP choice test completed successfully")
	})

	t.Run("error_recovery_and_retry", func(t *testing.T) {
		// Test that agent can recover from errors and continue
		responses := []string{
			"Let me check the host status.\n\n```starlark\nvalidate_host_present()\n```",
			"Good. Now let me try an invalid function.\n\n```starlark\ninvalid_function()\n```", // Invalid function
			"Let me try power cycling the node.\n\n```starlark\npower_cycle_node()\n```",
			"Power cycle successful. Node is operational.\n\n```starlark\nchoose(\"PRODUCTION\", \"Host validated and power cycled successfully - node operational despite initial error\")\n```",
		}

		llmSim, err := llmsim.NewLLMSimulator(responses)
		if err != nil {
			t.Fatalf("Failed to create LLM simulator: %v", err)
		}

		_, err = llmSim.Start(t)
		if err != nil {
			t.Fatalf("Failed to start LLM simulator: %v", err)
		}
		defer llmSim.Stop()

		scriptName := "agent_error_recovery.star"
		script := agentRunbooksConfig + `
def validate_host_present():
	'''Validate host is reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))

def power_cycle_node():
	'''Power cycle the node'''
	result = runbooks.power_cycle_node(param("runbooks", "cluster_config"), param("node", "id"))
	if not result.success:
		fail("power cycle did not confirm the reboot")
	return result

def main_fn():
	"""Test error recovery during agent execution.

	Returns:
	    any: workflow result.
	"""
	
	tools = [
		validate_host_present,
		power_cycle_node
	]
	
	problem_prompt = """Quick health check and recovery needed for node."""
	
	choices = {
		"PRODUCTION": "Node is healthy",
		"REPAIR": "Node needs repair",
		"HELP": "Need help"
	}
	
	tool_params = {"runbooks": {"cluster_config": config()}, "node": {"id": "gpu-node-01"}}
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	testing.assert(result.choice, "PRODUCTION")
	testing.assert(result.total_errors, 1)  # Only invalid_function()
	testing.assert(result.iterations_to_choice, 4)
	
	return result

register_workflow(main_fn)
`

		env, _ := newMCSRunbooksTestEnvironment(t, nil,
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmSim.GetModuleConfig()),
			WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
		err = wfRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Agent workflow failed: %v", err)
		}

		env.DebugWorkflow(wfRun)

		log.Info("Error recovery test completed successfully")
	})

	t.Run("error_choice_on_tool_failure", func(t *testing.T) {
		// Test that agent returns ERROR choice when tools fail to load
		// Using a simple LLM simulator response
		responses := []string{
			"I'll check the non-existent tool.\n\n```starlark\nnon_existent_tool()\n```",
		}

		llmSim, err := llmsim.NewLLMSimulator(responses)
		if err != nil {
			t.Fatalf("Failed to create LLM simulator: %v", err)
		}

		_, err = llmSim.Start(t)
		if err != nil {
			t.Fatalf("Failed to start LLM simulator: %v", err)
		}
		defer llmSim.Stop()

		scriptName := "agent_error_choice.star"
		script := `
def main_fn():
	"""Test ERROR choice when tool loading fails.

	Returns:
	    any: workflow result.
	"""
	
	problem_prompt = """Quick check needed."""
	
	choices = {
		"PRODUCTION": "Healthy",
		"REPAIR": "Needs repair",
		"HELP": "Need help"
	}
	
	tool_params = {"cluster": {"id": "test-cluster"}, "node": {"id": "test-node"}}
	
	tools = []
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	print("Choice: " + result.choice)
	print("Description: " + result.description)
	
	return result

register_workflow(main_fn)
`

		env := NewTestEnvironment(t,
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmSim.GetModuleConfig()),
			WithModuleConfig("agent", `
max_iterations = 5
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
		var result interface{}
		err = wfRun.Get(t.Context(), &result)
		if err != nil {
			t.Fatalf("Workflow failed unexpectedly: %v", err)
		}

		env.DebugWorkflow(wfRun)
		log.Info("ERROR choice test completed", "result", result)
	})

	t.Run("minimal_single_check_choice", func(t *testing.T) {
		// Test that agent can make a quick decision with minimal checks
		responses := []string{
			"I'll validate the host to confirm it's operational.\n\n```starlark\nvalidate_host_present()\n```",
			"Host is confirmed reachable and operational. No issues detected.\n\n```starlark\nchoose(\"PRODUCTION\", \"Host validation successful - node is operational\")\n```",
		}

		llmSim, err := llmsim.NewLLMSimulator(responses)
		if err != nil {
			t.Fatalf("Failed to create LLM simulator: %v", err)
		}

		_, err = llmSim.Start(t)
		if err != nil {
			t.Fatalf("Failed to start LLM simulator: %v", err)
		}
		defer llmSim.Stop()

		scriptName := "agent_minimal_check.star"
		script := agentRunbooksConfig + `
def validate_host_present():
	'''Validate host is reachable'''
	return runbooks.validate_host_present(param("runbooks", "cluster_config"), param("node", "id"))

def main_fn():
	"""Test minimal checks leading to quick decision.

	Returns:
	    any: workflow result.
	"""
	
	tools = [validate_host_present]
	
	problem_prompt = """Node appears healthy. Quick validation needed."""
	
	choices = {
		"PRODUCTION": "Confirm healthy",
		"REPAIR": "Needs repair",
		"HELP": "Unsure"
	}
	
	tool_params = {"runbooks": {"cluster_config": config()}, "node": {"id": "gpu-node-01"}}
	
	result = agent.execute(problem_prompt, choices, tools, tool_params)
	
	testing.assert(result.choice, "PRODUCTION")
	testing.assert(result.iterations_to_choice, 2)  # Just one check then decision
	testing.assert(result.total_errors, 0)
	
	return result

register_workflow(main_fn)
`

		env, _ := newMCSRunbooksTestEnvironment(t, nil,
			WithScript(scriptName, script),
			WithModuleConfig("testing", ""),
			WithModuleConfig("history", ""),
			WithModuleConfig("llm", llmSim.GetModuleConfig()),
			WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
			WithModuleConfig("signalstore", ""),
		)

		wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
		err = wfRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Agent workflow failed: %v", err)
		}

		env.DebugWorkflow(wfRun)

		log.Info("Minimal check test completed successfully")
	})
}

// TestAgentRunbooksIntegration validates the integration between agent.execute and runbooks.validate_host_present
// This test ensures:
// 1. Agent can properly invoke runbooks functions through Starlark tools
// 2. Tool parameters are correctly passed from agent to runbooks
// 3. Runbooks executes commands through its simulators
// 4. Agent receives and processes the result correctly
func TestAgentRunbooksIntegration(t *testing.T) {
	t.Parallel()

	// Setup: Create SSH simulator for command execution
	sim, err := sshsim.NewSSHSimulator(true)
	if err != nil {
		t.Fatalf("Failed to create SSH simulator: %v", err)
	}
	sim.AddUserPassword("testuser", "testpassword")

	// Track command execution to validate the integration is working
	echoCommandExecuted := false

	// Register handler for the "echo test" command that runbooks.validate_host_present executes
	pattern := regexp.MustCompile("echo test")
	err = sim.RegisterExecution(pattern, func(statement string, envVars map[string]string, count int) (int, string, string, bool) {
		echoCommandExecuted = true
		// Reaching the simulator confirms test-node-1 resolved to the SSH target.
		t.Logf("✓ Runbooks executed validation command via ssh: %s", statement)

		return 0, "test", "", false // Success
	})
	if err != nil {
		t.Fatalf("Failed to register echo execution: %v", err)
	}

	// Catch-all for any other commands
	err = sim.RegisterExecution(nil, func(statement string, envVars map[string]string, count int) (int, string, string, bool) {
		return 0, "success", "", false
	})
	if err != nil {
		t.Fatalf("Failed to register default execution: %v", err)
	}

	// Setup LLM simulator - it will call the tool then make a choice based on result
	llmResponses := []string{
		"I'll validate the host to ensure it's reachable and healthy.\n\n```starlark\nvalidate_host_present()\n```",
		"The host validation was successful. The host is reachable and responding correctly.\n\n```starlark\nchoose('PRODUCTION', 'Host is healthy and reachable')\n```",
	}
	llmSim, err := llmsim.NewLLMSimulator(llmResponses)
	if err != nil {
		t.Fatalf("Failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	script := `
def validate_host_present():
	'''Validate that the host is present and reachable'''
	cfg = param("runbooks", "cluster_config")
	node_id = param("runbooks", "node_id")
	return runbooks.validate_host_present(cfg, node_id, fail_on_error=False)

def main_fn():
	"""Run the workflow.

	Returns:
	    any: workflow result.
	"""
	cluster_config = runbooks.cluster_config("test-cluster")
	
	tools = [validate_host_present]
	
	result = agent.execute(
		"Check if node test-node-1 is healthy and reachable",
		{"PRODUCTION": "Node is healthy", "HELP": "Node has issues"},
		tools,
		{"runbooks": {"cluster_config": cluster_config, "node_id": "test-node-1"}}
	)
	
	testing.assert(result.choice, "PRODUCTION")
	testing.assert(result.iterations_to_choice, 2)
	testing.assert(result.total_errors, 0)
	testing.assert(result.max_iterations_reached, False)
	
	return result

register_workflow(main_fn)
`

	// Create test environment with all required modules
	env := NewTestEnvironment(t,
		WithScript("test.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
			sync_interval = "5m"
			breakfix_batch_size = 5
			scontrol_node_tag = "scontrol-host"
			managed_cluster_ids = ["test-cluster"]
		`),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("runbooks", `
			secrets.ARTIFACTORY_TOKEN = "#artifactory-token#"
			secrets.ENTRA_CLIENT_ID = "#entra-client-id#"
			secrets.ENTRA_CLIENT_SECRET = "#entra-client-secret#"
			secrets.NVCR_TOKEN = "#nvcr-token#"
			secrets.REDFISH_PASSWORD = "#redfish-password#"
			secrets.WFRUN_AWS_ACCESS_KEY_ID = "#wfrun-aws-access-key-id#"
			secrets.WFRUN_AWS_S3_ENDPOINT = "#wfrun-aws-s3-endpoint#"
			secrets.WFRUN_AWS_SECRET_ACCESS_KEY = "#wfrun-aws-secret-access-key#"
			secrets.WFRUN_AZURE_APP_CLIENT_SECRET = "#wfrun-azure-app-client-secret#"
			secrets.WFRUN_BUCKET_NAME = "#wfrun-bucket-name#"
			secrets.WFRUN_BUCKET_REGION = "#wfrun-bucket-region#"
			secrets.WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT = "#wfrun-otel-exporter-otlp-metrics-endpoint#"
			secrets.WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT = "#wfrun-otel-exporter-otlp-traces-endpoint#"
			secrets.WFRUN_SLACK_WEBHOOK = "#wfrun-slack-webhook#"
		`),
		WithModuleConfig("command", `
			execution_method = "ssh"
			default_timeout = "1m"
		`),
		WithModuleConfig("signalstore", ``),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
			max_iterations = 3
			require_approval = false
		`),
		WithSimulator("ssh", sim),
	)

	// Register the test node in the node registry
	// Point the node at the SSH simulator (127.0.0.1) so the command executor reaches it.
	err = registerTestNodes(t, env.Pool, "test-cluster", []string{}, []string{"test-node-1"}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		t.Fatalf("Failed to populate test nodes: %v", err)
	}

	// Execute the workflow
	wf := env.RunWorkflow("test.star", "main_fn", nil)

	// Wait for workflow completion and check result
	var result interface{}
	err = wf.Get(t.Context(), &result)
	if err != nil {
		t.Fatalf("Agent+Runbooks integration workflow failed: %v", err)
	}

	// Verify the integration actually worked - command was executed via runbooks
	if !echoCommandExecuted {
		t.Fatalf("Integration failure: Runbooks never executed the validation command")
	}

	t.Logf("✅ Agent+Runbooks integration validated - command executed successfully")
}

// registerTestNodes populates the node registry with test nodes
func registerTestNodes(t *testing.T, pool *pgxpool.Pool, clusterName string, controlHosts []string, computeNodes []string, nodeIP netip.Addr) error {
	populator := registryhelper.NewPopulator(noderegistry.NewNodeRegistryStore(pool, nil))
	var nodes []*noderegistry.DatacenterNode

	for _, hostname := range controlHosts {
		nodes = append(nodes, registryhelper.NewNodeBuilder("control-node-"+hostname).
			WithClusterID(clusterName).
			WithHostname(hostname).
			WithIP(nodeIP).
			Build())
	}

	for _, nodeID := range computeNodes {
		nodes = append(nodes, registryhelper.NewNodeBuilder(nodeID).
			WithClusterID(clusterName).
			WithHostname("some-node").
			WithIP(nodeIP).
			Build())
	}

	return populator.PopulateNodes(t.Context(), nodes)
}

// TestAgentSelfIndexing_Success verifies all 3 tables are correctly populated on successful completion.
func TestAgentSelfIndexing_Success(t *testing.T) {
	t.Parallel()

	// 3 iterations: tool_a, tool_b, then choose
	responses := []string{
		"Calling tool_a first.\n\n```starlark\ntool_a()\n```",
		"Now calling tool_b.\n\n```starlark\ntool_b()\n```",
		"All checks passed.\n\n```starlark\nchoose(\"HEALTHY\", \"System is operational\")\n```",
	}

	llmSim, err := llmsim.NewLLMSimulator(responses)
	if err != nil {
		t.Fatalf("Failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	script := `
def tool_a():
	'''Tool A for checking'''
	return "result_from_a"

def tool_b():
	'''Tool B for validation'''
	return "result_from_b"

def main_fn():
	"""Run the workflow.

	Returns:
	    any: workflow result.
	"""
	result = agent.execute(
		"Check system health",
		{"HEALTHY": "System healthy", "UNHEALTHY": "System has issues"},
		[tool_a, tool_b],
		{},
		label="test-success"
	)
	testing.assert(result.choice, "HEALTHY")
	return result

register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript("test.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("signalstore", ``),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
max_iterations = 5
require_approval = false`),
	)

	wfRun := env.RunWorkflow("test.star", "main_fn", nil)
	err = wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	// 1. Verify agent_runs table
	var (
		runID            int64
		workflowID       string
		agentLabel       string
		status           string
		finalChoice      string
		finalDescription string
		initialPrompt    string
		currentIteration int
		completedAt      *string
	)
	err = env.Pool.QueryRow(t.Context(), `
		SELECT id, workflow_id, agent_label, status, final_choice, final_description, 
		       initial_prompt, current_iteration, completed_at::text
		FROM agent_runs WHERE agent_label = 'test-success'
	`).Scan(&runID, &workflowID, &agentLabel, &status, &finalChoice, &finalDescription,
		&initialPrompt, &currentIteration, &completedAt)
	if err != nil {
		t.Fatalf("Failed to query agent_runs: %v", err)
	}

	if runID == 0 {
		t.Error("Expected runID > 0")
	}
	if workflowID == "" {
		t.Error("Expected non-empty workflow_id")
	}
	if agentLabel != "test-success" {
		t.Errorf("Expected agent_label 'test-success', got %q", agentLabel)
	}
	if status != "COMPLETED" {
		t.Errorf("Expected status 'COMPLETED', got %q", status)
	}
	if finalChoice != "HEALTHY" {
		t.Errorf("Expected final_choice 'HEALTHY', got %q", finalChoice)
	}
	if finalDescription != "System is operational" {
		t.Errorf("Expected final_description 'System is operational', got %q", finalDescription)
	}
	if !strings.Contains(initialPrompt, "Check system health") {
		t.Errorf("Expected initial_prompt to contain 'Check system health', got %q", initialPrompt)
	}
	// current_iteration should be 2 or 3 (depends on when state update fires vs completion)
	if currentIteration < 2 || currentIteration > 3 {
		t.Errorf("Expected current_iteration 2-3, got %d", currentIteration)
	}
	if completedAt == nil {
		t.Error("Expected completed_at to be set")
	}

	// 2. Verify agent_messages table (exact sequence)
	type messageRow struct {
		sequenceID int
		iteration  int
		role       string
		content    string
	}
	rows, err := env.Pool.Query(t.Context(), `
		SELECT sequence_id, iteration, role, content 
		FROM agent_messages WHERE agent_run_id = $1 
		ORDER BY sequence_id ASC
	`, runID)
	if err != nil {
		t.Fatalf("Failed to query agent_messages: %v", err)
	}
	defer rows.Close()

	var messages []messageRow
	for rows.Next() {
		var m messageRow
		if scanErr := rows.Scan(&m.sequenceID, &m.iteration, &m.role, &m.content); scanErr != nil {
			t.Fatalf("Failed to scan message: %v", scanErr)
		}
		messages = append(messages, m)
	}

	// Expected messages: system (0), user prompt (0), assistant (1), user result (1),
	//                    assistant (2), user result (2), assistant (3)
	if len(messages) < 5 {
		t.Errorf("Expected at least 5 messages, got %d", len(messages))
	}

	// Verify first message is system prompt
	if len(messages) > 0 && messages[0].role != "system" {
		t.Errorf("First message should be 'system', got %q", messages[0].role)
	}

	// Verify we have all 3 roles
	roleSet := make(map[string]bool)
	for _, m := range messages {
		roleSet[m.role] = true
	}
	if !roleSet["system"] || !roleSet["user"] || !roleSet["assistant"] {
		t.Errorf("Expected all 3 roles (system, user, assistant), got %v", roleSet)
	}

	// Verify assistant messages contain LLM responses
	assistantCount := 0
	for _, m := range messages {
		if m.role == "assistant" {
			assistantCount++
			if m.content == "" {
				t.Errorf("Assistant message at sequence %d has empty content", m.sequenceID)
			}
		}
	}
	if assistantCount != 3 {
		t.Errorf("Expected 3 assistant messages, got %d", assistantCount)
	}

	// 3. Verify agent_tool_calls table (exact tool sequence)
	type toolCallRow struct {
		sequenceID int
		iteration  int
		toolName   string
		toolOutput *string
	}
	tcRows, err := env.Pool.Query(t.Context(), `
		SELECT sequence_id, iteration, tool_name, tool_output 
		FROM agent_tool_calls WHERE agent_run_id = $1 
		ORDER BY sequence_id ASC
	`, runID)
	if err != nil {
		t.Fatalf("Failed to query agent_tool_calls: %v", err)
	}
	defer tcRows.Close()

	var toolCalls []toolCallRow
	for tcRows.Next() {
		var tc toolCallRow
		if scanErr := tcRows.Scan(&tc.sequenceID, &tc.iteration, &tc.toolName, &tc.toolOutput); scanErr != nil {
			t.Fatalf("Failed to scan tool call: %v", scanErr)
		}
		toolCalls = append(toolCalls, tc)
	}

	// Should have exactly 2 tool calls (tool_a, tool_b) - choose() may or may not be indexed
	if len(toolCalls) < 2 {
		t.Errorf("Expected at least 2 tool calls, got %d", len(toolCalls))
	}

	// Verify tool_a was called in iteration 1
	foundToolA := false
	for _, tc := range toolCalls {
		if tc.toolName == "tool_a" {
			foundToolA = true
			if tc.iteration != 1 {
				t.Errorf("Expected tool_a in iteration 1, got %d", tc.iteration)
			}
			if tc.toolOutput == nil || !strings.Contains(*tc.toolOutput, "result_from_a") {
				t.Errorf("Expected tool_a output to contain 'result_from_a', got %v", tc.toolOutput)
			}
		}
	}
	if !foundToolA {
		t.Error("Expected to find tool_a in tool calls")
	}

	// Verify tool_b was called in iteration 2
	foundToolB := false
	for _, tc := range toolCalls {
		if tc.toolName == "tool_b" {
			foundToolB = true
			if tc.iteration != 2 {
				t.Errorf("Expected tool_b in iteration 2, got %d", tc.iteration)
			}
			if tc.toolOutput == nil || !strings.Contains(*tc.toolOutput, "result_from_b") {
				t.Errorf("Expected tool_b output to contain 'result_from_b', got %v", tc.toolOutput)
			}
		}
	}
	if !foundToolB {
		t.Error("Expected to find tool_b in tool calls")
	}
}

// TestAgentSelfIndexing_MaxIterations verifies indexing when max iterations is hit without a choice.
func TestAgentSelfIndexing_MaxIterations(t *testing.T) {
	t.Parallel()

	// Agent never makes a choice - just keeps calling tools until max iterations
	responses := []string{
		"Check iteration 1.\n\n```starlark\ncheck()\n```",
		"Check iteration 2.\n\n```starlark\ncheck()\n```",
		"Check iteration 3.\n\n```starlark\ncheck()\n```",
	}

	llmSim, err := llmsim.NewLLMSimulator(responses)
	if err != nil {
		t.Fatalf("Failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	script := `
def check():
	'''Check something'''
	return "still_checking"

def main_fn():
	"""Run the workflow.

	Returns:
	    any: workflow result.
	"""
	result = agent.execute(
		"Keep checking forever",
		{"DONE": "Finished checking"},
		[check],
		{},
		label="test-maxiter"
	)
	# Should default to ERROR when max iterations reached
	testing.assert(result.choice, "ERROR")
	testing.assert(result.max_iterations_reached, True)
	testing.assert(result.iterations_to_choice, 3)
	return result

register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript("test.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("signalstore", ``),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
max_iterations = 3
require_approval = false`),
	)

	wfRun := env.RunWorkflow("test.star", "main_fn", nil)
	err = wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	// 1. Verify agent_runs table for error scenario
	var (
		runID            int64
		agentLabel       string
		status           string
		finalChoice      string
		currentIteration int
		completedAt      *string
	)
	err = env.Pool.QueryRow(t.Context(), `
		SELECT id, agent_label, status, COALESCE(final_choice, ''), 
		       current_iteration, completed_at::text
		FROM agent_runs WHERE agent_label = 'test-maxiter'
	`).Scan(&runID, &agentLabel, &status, &finalChoice, &currentIteration, &completedAt)
	if err != nil {
		t.Fatalf("Failed to query agent_runs: %v", err)
	}

	if runID == 0 {
		t.Error("Expected runID > 0")
	}
	if agentLabel != "test-maxiter" {
		t.Errorf("Expected agent_label 'test-maxiter', got %q", agentLabel)
	}
	// Status should be ERROR when max iterations reached
	if status != "ERROR" {
		t.Errorf("Expected status 'ERROR', got %q", status)
	}
	if finalChoice != "ERROR" {
		t.Errorf("Expected final_choice 'ERROR', got %q", finalChoice)
	}
	if currentIteration != 3 {
		t.Errorf("Expected current_iteration 3 (max_iterations), got %d", currentIteration)
	}
	if completedAt == nil {
		t.Error("Expected completed_at to be set even on error")
	}

	// 2. Verify all 3 tool calls were indexed (one per iteration)
	type toolCallRow struct {
		sequenceID int
		iteration  int
		toolName   string
		toolOutput *string
	}
	tcRows, err := env.Pool.Query(t.Context(), `
		SELECT sequence_id, iteration, tool_name, tool_output 
		FROM agent_tool_calls WHERE agent_run_id = $1 
		ORDER BY iteration ASC
	`, runID)
	if err != nil {
		t.Fatalf("Failed to query agent_tool_calls: %v", err)
	}
	defer tcRows.Close()

	var toolCalls []toolCallRow
	for tcRows.Next() {
		var tc toolCallRow
		if scanErr := tcRows.Scan(&tc.sequenceID, &tc.iteration, &tc.toolName, &tc.toolOutput); scanErr != nil {
			t.Fatalf("Failed to scan tool call: %v", scanErr)
		}
		toolCalls = append(toolCalls, tc)
	}

	// Should have exactly 3 tool calls (one per iteration)
	if len(toolCalls) != 3 {
		t.Errorf("Expected exactly 3 tool calls, got %d", len(toolCalls))
	}

	// Verify each iteration has a check() call
	for i, tc := range toolCalls {
		expectedIteration := i + 1
		if tc.iteration != expectedIteration {
			t.Errorf("Tool call %d: expected iteration %d, got %d", i, expectedIteration, tc.iteration)
		}
		if tc.toolName != "check" {
			t.Errorf("Tool call %d: expected tool_name 'check', got %q", i, tc.toolName)
		}
		if tc.toolOutput == nil || !strings.Contains(*tc.toolOutput, "still_checking") {
			t.Errorf("Tool call %d: expected output containing 'still_checking', got %v", i, tc.toolOutput)
		}
	}

	// 3. Verify messages were recorded for all iterations
	var msgCount int
	err = env.Pool.QueryRow(t.Context(), `
		SELECT COUNT(*) FROM agent_messages WHERE agent_run_id = $1
	`, runID).Scan(&msgCount)
	if err != nil {
		t.Fatalf("Failed to query message count: %v", err)
	}
	// Should have: system + user prompt + (assistant + user result) * 3 iterations = at least 8
	if msgCount < 5 {
		t.Errorf("Expected at least 5 messages, got %d", msgCount)
	}
}

// TestAgentHydration_ReconstructsDeletedIndex verifies hydration rebuilds index from Temporal history.
func TestAgentHydration_ReconstructsDeletedIndex(t *testing.T) {
	t.Parallel()

	responses := []string{
		"Calling diagnostic tool.\n\n```starlark\ndiagnose()\n```",
		"Diagnosis complete.\n\n```starlark\nchoose(\"PASS\", \"All diagnostics passed\")\n```",
	}

	llmSim, err := llmsim.NewLLMSimulator(responses)
	if err != nil {
		t.Fatalf("Failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	script := `
def diagnose():
	'''Run diagnostics'''
	return "diagnostics_ok"

def main_fn():
	"""Run the workflow.

	Returns:
	    any: workflow result.
	"""
	result = agent.execute(
		"Run system diagnostics",
		{"PASS": "Diagnostics passed", "FAIL": "Diagnostics failed"},
		[diagnose],
		{},
		label="test-hydration"
	)
	testing.assert(result.choice, "PASS")
	return result

register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript("test.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("signalstore", ``),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
max_iterations = 5
require_approval = false`),
	)

	wfRun := env.RunWorkflow("test.star", "main_fn", nil)
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	// Get original counts before deletion
	var runID int64
	var originalWorkflowID, originalRunID string
	err = env.Pool.QueryRow(t.Context(),
		`SELECT id, workflow_id, run_id FROM agent_runs WHERE agent_label = 'test-hydration'`,
	).Scan(&runID, &originalWorkflowID, &originalRunID)
	if err != nil {
		t.Fatalf("Failed to query agent_runs: %v", err)
	}
	requireKeywordSearchAttributeAbsent(t, describeWorkflowRun(t, env, originalWorkflowID, originalRunID), core.SearchAttributeTenantUUID)

	var originalMsgCount, originalToolCount int
	_ = env.Pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM agent_messages WHERE agent_run_id = $1`, runID).Scan(&originalMsgCount)
	_ = env.Pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM agent_tool_calls WHERE agent_run_id = $1`, runID).Scan(&originalToolCount)

	// Delete all index data
	_, _ = env.Pool.Exec(t.Context(), `DELETE FROM agent_tool_calls WHERE agent_run_id = $1`, runID)
	_, _ = env.Pool.Exec(t.Context(), `DELETE FROM agent_messages WHERE agent_run_id = $1`, runID)
	_, _ = env.Pool.Exec(t.Context(), `DELETE FROM agent_runs WHERE id = $1`, runID)

	// Run hydration
	hydrateResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		t.Context(),
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 60 * time.Second,
		},
		agent.HydrateAgentsWorkflowName,
		agent.HydrateAgentsArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start hydration workflow: %v", err)
	}

	var hydrateRes agent.HydrateAgentsResult
	if err = hydrateResult.Get(t.Context(), &hydrateRes); err != nil {
		t.Fatalf("Hydration workflow failed: %v", err)
	}
	if hydrateRes.ProcessedCount == 0 {
		t.Error("Expected hydration to process at least 1 workflow")
	}

	// Verify reconstructed data
	var newRunID int64
	var newLabel, newStatus string
	var newFinalChoice *string
	err = env.Pool.QueryRow(t.Context(), `
		SELECT id, agent_label, status, final_choice FROM agent_runs WHERE workflow_id = $1 AND run_id = $2
	`, originalWorkflowID, originalRunID).Scan(&newRunID, &newLabel, &newStatus, &newFinalChoice)
	if err != nil {
		t.Fatalf("Failed to query hydrated agent_runs: %v", err)
	}

	if newLabel != "test-hydration" {
		t.Errorf("Expected agent_label 'test-hydration', got %q", newLabel)
	}
	if newStatus != "COMPLETED" {
		t.Errorf("Expected status 'COMPLETED', got %q", newStatus)
	}
	if newFinalChoice == nil || *newFinalChoice != "PASS" {
		t.Errorf("Expected final_choice 'PASS', got %v", newFinalChoice)
	}

	// Verify counts match original
	var hydratedMsgCount, hydratedToolCount int
	_ = env.Pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM agent_messages WHERE agent_run_id = $1`, newRunID).Scan(&hydratedMsgCount)
	_ = env.Pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM agent_tool_calls WHERE agent_run_id = $1`, newRunID).Scan(&hydratedToolCount)

	if hydratedMsgCount != originalMsgCount {
		t.Errorf("Message count mismatch: original=%d, hydrated=%d", originalMsgCount, hydratedMsgCount)
	}
	if hydratedToolCount != originalToolCount {
		t.Errorf("Tool call count mismatch: original=%d, hydrated=%d", originalToolCount, hydratedToolCount)
	}

	// Verify message details
	rows, err := env.Pool.Query(t.Context(),
		`SELECT role, content FROM agent_messages WHERE agent_run_id = $1 ORDER BY sequence_id`, newRunID)
	if err != nil {
		t.Fatalf("Failed to query messages: %v", err)
	}
	defer rows.Close()

	var roles []string
	hasPromptContent := false
	for rows.Next() {
		var role, content string
		_ = rows.Scan(&role, &content)
		roles = append(roles, role)
		if strings.Contains(content, "Run system diagnostics") {
			hasPromptContent = true
		}
	}
	if len(roles) == 0 {
		t.Error("Expected messages to be hydrated")
	}
	if roles[0] != "system" {
		t.Errorf("Expected first message role 'system', got %q", roles[0])
	}
	if !hasPromptContent {
		t.Error("Expected prompt content in messages")
	}

	// Verify tool call details
	var toolName string
	var toolOutput *string
	err = env.Pool.QueryRow(t.Context(),
		`SELECT tool_name, tool_output FROM agent_tool_calls WHERE agent_run_id = $1 AND tool_name = 'diagnose'`, newRunID,
	).Scan(&toolName, &toolOutput)
	if err != nil {
		t.Errorf("Failed to find diagnose tool call: %v", err)
	} else {
		if toolOutput == nil || !strings.Contains(*toolOutput, "diagnostics_ok") {
			t.Errorf("Expected tool output containing 'diagnostics_ok', got %v", toolOutput)
		}
	}
}

// TestAgentReconciliation_TerminatedWorkflow verifies reconciliation corrects status for terminated workflows.
func TestAgentReconciliation_TerminatedWorkflow(t *testing.T) {
	t.Parallel()

	// Agent that runs forever until terminated
	responses := []string{
		"Checking...\n\n```starlark\ncheck()\n```",
		"Still checking...\n\n```starlark\ncheck()\n```",
		"Keep checking...\n\n```starlark\ncheck()\n```",
		"More checking...\n\n```starlark\ncheck()\n```",
		"Even more...\n\n```starlark\ncheck()\n```",
	}

	llmSim, err := llmsim.NewLLMSimulator(responses)
	if err != nil {
		t.Fatalf("Failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	script := `
def check():
	'''Check something'''
	return "still_running"

def main_fn():
	"""Run the workflow.

	Returns:
	    any: workflow result.
	"""
	result = agent.execute(
		"Keep checking until done",
		{"DONE": "Finished"},
		[check],
		{},
		label="test-reconcile"
	)
	return result

register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript("test.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("signalstore", ``),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
max_iterations = 10
require_approval = false`),
	)

	// Start workflow (don't wait for completion)
	wfRun := env.RunWorkflow("test.star", "main_fn", nil)

	// Wait for workflow to start and index itself
	time.Sleep(500 * time.Millisecond)

	// Verify it's indexed as RUNNING
	var runID int64
	var status string
	for i := 0; i < 10; i++ {
		err = env.Pool.QueryRow(t.Context(),
			`SELECT id, status FROM agent_runs WHERE agent_label = 'test-reconcile'`,
		).Scan(&runID, &status)
		if err == nil && status == "RUNNING" {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if status != "RUNNING" {
		t.Fatalf("Expected status RUNNING, got %q", status)
	}

	// Terminate the workflow
	err = env.TemporalService.GetClient().TerminateWorkflow(t.Context(), wfRun.GetID(), wfRun.GetRunID(), "test termination")
	if err != nil {
		t.Fatalf("Failed to terminate workflow: %v", err)
	}

	// Make the run appear stale (>1 hour old) so reconciliation picks it up
	_, err = env.Pool.Exec(t.Context(),
		`UPDATE agent_runs SET started_at = NOW() - INTERVAL '2 hours' WHERE id = $1`, runID)
	if err != nil {
		t.Fatalf("Failed to update started_at: %v", err)
	}

	// Run reconciliation
	reconcileResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		t.Context(),
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 60 * time.Second,
		},
		agent.ReconcileAgentsWorkflowName,
		agent.ReconcileAgentsArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start reconciliation workflow: %v", err)
	}

	var reconcileRes agent.ReconcileAgentsResult
	if err = reconcileResult.Get(t.Context(), &reconcileRes); err != nil {
		t.Fatalf("Reconciliation workflow failed: %v", err)
	}

	if reconcileRes.CorrectedCount == 0 {
		t.Error("Expected reconciliation to correct at least 1 workflow")
	}

	// Verify status was updated to TERMINATED
	var newStatus, finalChoice string
	err = env.Pool.QueryRow(t.Context(),
		`SELECT status, COALESCE(final_choice, '') FROM agent_runs WHERE id = $1`, runID,
	).Scan(&newStatus, &finalChoice)
	if err != nil {
		t.Fatalf("Failed to query updated status: %v", err)
	}

	if newStatus != "TERMINATED" {
		t.Errorf("Expected status 'TERMINATED', got %q", newStatus)
	}
	if finalChoice != "TERMINATED" {
		t.Errorf("Expected final_choice 'TERMINATED', got %q", finalChoice)
	}
}

// TestAgentWorkflow_LoadToolsFromHelper verifies that an agent can use tool
// functions loaded from a separate helper script via load().
func TestAgentWorkflow_LoadToolsFromHelper(t *testing.T) {
	llmSim, err := llmsim.NewLLMSimulator([]string{
		"Check health.\n\n```starlark\ncompute_health_score()\n```",
		"Decide.\n\n```starlark\nchoose(\"HEALTHY\", \"Score is acceptable\")\n```",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = llmSim.Start(t); err != nil {
		t.Fatal(err)
	}
	defer llmSim.Stop()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ""),
		WithModuleConfig("history", ""),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
max_iterations = 5
require_approval = false`),
		WithModuleConfig("signalstore", ""),
	)

	if err = env.SeedScripts(map[string]string{
		"math_tools.star": `
def compute_health_score():
    '''Compute the server's health score.'''
    return 100 - (param("metrics", "cpu") + param("metrics", "memory")) // 2
`,
		"agent_load_test.star": `
load("math_tools.star", "compute_health_score")

def main_fn():
    """Agent workflow that uses a loaded tool function.

    Returns:
        any: workflow result.
    """
    result = agent.execute(
        "Compute the health score and decide whether the server is healthy.",
        {"HEALTHY": "Score is acceptable", "UNHEALTHY": "Score is too low"},
        [compute_health_score],
        {"metrics": {"cpu": 30, "memory": 40}},
    )
    testing.assert(result.choice, "HEALTHY")
    testing.assert(result.total_errors, 0)
    return result

register_workflow(main_fn)
`,
	}); err != nil {
		t.Fatal(err)
	}

	wfRun := env.RunWorkflow("agent_load_test.star", "main_fn", nil)
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Agent workflow with loaded tools failed: %v", err)
	}
}
