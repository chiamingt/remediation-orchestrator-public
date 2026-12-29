// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// This file names the touchless pipeline's script, workflows and run-selection
// tags in code, for the callers that address that pipeline directly. Which
// pipelines a tenant runs is its pipeline registry's answer, not this file's
//
// TODO: delete this file once the APIs no longer default to this scope and
// take a registered pipeline's name instead
package pipeline

const (
	// E2ETouchlessPipelineTag selects runs launched by the production Touchless pipeline
	E2ETouchlessPipelineTag = "e2e_touchless_pipeline"
	// E2ETouchlessSpecPipelineTag selects runs launched by the spec-driven pipeline
	E2ETouchlessSpecPipelineTag = "e2e_touchless_spec_pipeline"

	// TouchlessPipelineScriptName and TouchlessPipelineEntrypointName identify
	// the touchless pipeline scope
	TouchlessPipelineScriptName         = "e2e_touchless_pipeline.star"
	TouchlessPipelineEntrypointName     = "pipeline_main_live"
	TouchlessPipelineSpecEntrypointName = "pipeline_spec_main"
)

// TouchlessPipelineScope returns the touchless pipeline's scope
func TouchlessPipelineScope() PipelineScope {
	return PipelineScope{
		ScriptName:     TouchlessPipelineScriptName,
		EntrypointName: TouchlessPipelineEntrypointName,
	}
}

// TouchlessPipelineSpecScope returns the spec-driven pipeline's scope
func TouchlessPipelineSpecScope() PipelineScope {
	return PipelineScope{
		ScriptName:     TouchlessPipelineScriptName,
		EntrypointName: TouchlessPipelineSpecEntrypointName,
	}
}
