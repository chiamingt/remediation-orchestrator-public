// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"errors"
	"fmt"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// ErrNoRunningWorkflow refuses a scope resolution from a context that runs
// no script workflow, such as the REPL's: there is no pipeline to name
var ErrNoRunningWorkflow = errors.New("pipeline scope: this context runs no script workflow")

// ResolvedScope is the pipeline a tick runs as. Its fields are unexported,
// so only ResolveRunningScope yields one naming a pipeline; the zero value
// names none, and the store refuses its empty pair
type ResolvedScope struct {
	scope    PipelineScope
	scriptID uuid.UUID
	tag      string
}

// RunSelectionTag is the one tag the runs this pipeline launches carry and
// its reads select by, which is the pipeline's name
func (r ResolvedScope) RunSelectionTag() string {
	return r.tag
}

// Scope is the plain pair for activity arguments: the data converter drops
// unexported fields, so a ResolvedScope cannot cross into an activity
func (r ResolvedScope) Scope() PipelineScope {
	return r.scope
}

// ScriptID is the script version the tick runs, which the pipeline's specs
// are recorded under
func (r ResolvedScope) ScriptID() uuid.UUID {
	return r.scriptID
}

// ResolveRunningScope is the pipeline whose workflow this context executes,
// so a script cannot name another pipeline's pair. Its run-selection tag is
// name, the spec's name
func ResolveRunningScope(ctx workflow.Context, name string) (ResolvedScope, error) {
	tls, ok := scriptrt.GetThreadLocalStorageFromContext(ctx)
	if !ok {
		return ResolvedScope{}, ErrNoRunningWorkflow
	}
	running, ok := tls.RunningWorkflow()
	if !ok {
		return ResolvedScope{}, ErrNoRunningWorkflow
	}
	scope := PipelineScope{ScriptName: running.ScriptName, EntrypointName: running.Workflow}
	tag, err := runSelectionTag(scope, name)
	if err != nil {
		return ResolvedScope{}, fmt.Errorf("pipeline scope: %w", err)
	}
	return ResolvedScope{scope: scope, scriptID: running.ScriptID, tag: tag}, nil
}

// runSelectionTag is a pipeline's name: every run it launches carries the
// name, so an empty one would tag its runs with nothing
func runSelectionTag(scope PipelineScope, name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("pipeline %s/%s has no name, and its name is the tag its runs carry", scope.ScriptName, scope.EntrypointName)
	}
	return name, nil
}
