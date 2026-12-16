// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

const (
	importInitialBackoff = time.Minute
	statusPrefix         = "MAESTRO_CONTAINER_RUN_STATUS:"
	resultsPrefix        = "MAESTRO_CONTAINER_RUN_RESULTS:"
	resultsErrorPrefix   = "MAESTRO_CONTAINER_RUN_RESULTS_ERROR:"
)

// One idempotent program owns import, execution, result emission, and bounded
// cleanup so activity retries can safely reuse their deterministic paths.
//
//go:embed attempt.sh
var attemptScript string

type attemptStatus struct {
	phase            string
	reason           string
	exitCode         int
	resultsPresent   bool
	resultsOversized bool
	resultsJSON      []byte
}

type attemptTimeoutPolicy struct {
	ImageImportTimeout   time.Duration
	ImportRetryAllowance time.Duration
}

// Keep remote protocol parsing at one seam so command transport errors and
// container outcomes remain distinguishable to retry policy.
func (m *Module) executeAttempt(ctx workflow.Context, request RunRequest, paths runPaths, attempt uint, timeoutPolicy attemptTimeoutPolicy) (RunResult, error) {
	args, err := m.attemptCommandArgs(request, paths, attempt, timeoutPolicy)
	if err != nil {
		return RunResult{}, err
	}
	result, err := m.command.ExecuteCommand(ctx, args)
	if err != nil {
		return RunResult{}, fmt.Errorf("executing container attempt: %w", err)
	}
	if result == nil {
		return RunResult{}, fmt.Errorf("executing container attempt: command returned no result")
	}
	status, err := parseAttemptOutput(result.Stdout)
	if err != nil {
		// A returned command result means SSH transport completed. Fail closed as a
		// terminal protocol result so wrapper defects cannot consume the retry budget.
		message := fmt.Sprintf("container attempt protocol failed with exit code %d: %v", result.ExitCode, err)
		if stderr := strings.TrimSpace(result.Stderr); stderr != "" {
			message += ": " + stderr
		}
		return RunResult{
			Result:   ResultFail,
			Category: CategoryTransport,
			Message:  boundDiagnostic(message),
			ExitCode: result.ExitCode,
		}, nil
	}
	return classifyAttempt(status), nil
}

// Keep shell control values separate from opaque caller values while preserving
// deterministic environment ordering and caller-provided mount precedence.
//
//workflowcheck:ignore map iteration only collects keys before deterministic sorting.
func (m *Module) attemptCommandArgs(request RunRequest, paths runPaths, attempt uint, timeoutPolicy attemptTimeoutPolicy) (command.ExecuteCommandArgs, error) {
	imageReference, err := normalizeImageReference(request.ImageRef)
	if err != nil {
		return command.ExecuteCommandArgs{}, err
	}
	// Use the same checked derivation as request validation so the serialized
	// activity timeout cannot exceed the executor contract.
	importTimeout, preparationTimeout, workloadTimeout, outerTimeout, err := deriveAttemptTimeouts(request.Timeout, timeoutPolicy.ImageImportTimeout, timeoutPolicy.ImportRetryAllowance)
	if err != nil {
		return command.ExecuteCommandArgs{}, err
	}

	names := make([]string, 0, len(request.Environment))
	for name := range request.Environment {
		names = append(names, name)
	}
	// Numbered protocol slots must be replay-stable despite Go map iteration order.
	sort.Strings(names)
	attemptName := fmt.Sprintf("attempt-%d", attempt)
	environment := map[string]string{
		"MAESTRO_CONTAINER_IMAGE":                      imageReference,
		"MAESTRO_CONTAINER_NAME":                       paths.containerName + "-" + attemptName,
		"MAESTRO_CONTAINER_SQUASH_PATH":                paths.squashPath,
		"MAESTRO_CONTAINER_LOG_DIRECTORY":              path.Join(paths.logDirectory, attemptName),
		"MAESTRO_CONTAINER_TIMEOUT_SECONDS":            strconv.FormatInt(int64(workloadTimeout/time.Second), 10),
		"MAESTRO_CONTAINER_CLEANUP_TIMEOUT_SECONDS":    strconv.FormatInt(int64(cleanupTimeout/time.Second), 10),
		"MAESTRO_CONTAINER_CLEANUP_KILL_AFTER_SECONDS": strconv.FormatInt(int64(cleanupKillAfter/time.Second), 10),
		"MAESTRO_CONTAINER_RUN_AS_ROOT":                strconv.FormatBool(request.RunAsRoot),
		"MAESTRO_IMPORT_TIMEOUT_SECONDS":               strconv.FormatInt(int64(importTimeout/time.Second), 10),
		"MAESTRO_IMPORT_INITIAL_BACKOFF_SECONDS":       strconv.FormatInt(int64(importInitialBackoff/time.Second), 10),
		"MAESTRO_IMPORT_MAX_DURATION_SECONDS":          strconv.FormatInt(int64(preparationTimeout/time.Second), 10),
		"MAESTRO_CONTAINER_ENVIRONMENT_COUNT":          strconv.Itoa(len(names)),
		"MAESTRO_CONTAINER_MOUNT_COUNT":                strconv.Itoa(len(request.Mounts)),
		"MAESTRO_CONTAINER_COMMAND_COUNT":              strconv.Itoa(len(request.Command)),
	}
	if request.RegistryCredentials != nil {
		// Preserve placeholders here; the command module resolves secrets only at
		// the SSH activity boundary so raw values never enter workflow history.
		environment["MAESTRO_CONTAINER_REGISTRY_HOST"] = registryHost(imageReference)
		username := request.RegistryCredentials.LiteralUsername
		if username == "" {
			username = request.RegistryCredentials.Username.Placeholder
		}
		environment["MAESTRO_CONTAINER_REGISTRY_USER"] = username
		environment["MAESTRO_CONTAINER_REGISTRY_PASSWORD"] = request.RegistryCredentials.Password.Placeholder
	}
	for index, name := range names {
		environment[fmt.Sprintf("MAESTRO_CONTAINER_ENVIRONMENT_%d_NAME", index)] = name
		environment[fmt.Sprintf("MAESTRO_CONTAINER_ENVIRONMENT_%d_VALUE", index)] = request.Environment[name]
	}
	for index, mount := range request.Mounts {
		target := mount.Target
		if target == "" {
			target = mount.Source
		}
		value := path.Clean(mount.Source) + ":" + path.Clean(target)
		if mount.ReadOnly {
			// Explicit options replace Enroot's default bind and target creation.
			// Bind excludes existing submounts, and private blocks later host mounts.
			value += ":none:bind,x-create=auto,ro,private"
		}
		environment[fmt.Sprintf("MAESTRO_CONTAINER_MOUNT_%d", index)] = value
	}
	for index, argument := range request.Command {
		environment[fmt.Sprintf("MAESTRO_CONTAINER_COMMAND_%d", index)] = argument
	}
	return command.ExecuteCommandArgs{
		NodeID:      request.NodeID,
		Command:     attemptScript,
		Environment: environment,
		Timeout:     outerTimeout,
	}, nil
}

// Normalize shell-facing durations once and reserve headroom below the SSH
// activity limit for scheduling, setup, and heartbeat handling.
func deriveAttemptTimeouts(workload, imageImport, retryAllowance time.Duration) (time.Duration, time.Duration, time.Duration, time.Duration, error) {
	importTimeout, err := normalizeDuration(imageImport, "image import timeout")
	if err != nil {
		return 0, 0, 0, 0, err
	}
	preparationTimeout, err := addDurations(importTimeout, retryAllowance, "image preparation timeout")
	if err != nil {
		return 0, 0, 0, 0, err
	}
	workloadTimeout, err := normalizeDuration(workload, "container command timeout")
	if err != nil {
		return 0, 0, 0, 0, err
	}
	outerTimeout, err := addDurations(workloadTimeout, preparationTimeout, "container command timeout")
	if err != nil {
		return 0, 0, 0, 0, err
	}
	outerTimeout, err = addDurations(outerTimeout, cleanupGrace, "container command timeout")
	if err != nil {
		return 0, 0, 0, 0, err
	}
	if outerTimeout > maxAttemptCommandTimeout {
		return 0, 0, 0, 0, fmt.Errorf("container command timeout exceeds executor limit of %s", maxAttemptCommandTimeout)
	}
	return importTimeout, preparationTimeout, workloadTimeout, outerTimeout, nil
}

// Parse only exact, single-use protocol markers so ordinary command output
// cannot be mistaken for trusted status or result data.
func parseAttemptOutput(stdout string) (attemptStatus, error) {
	var status attemptStatus
	statusSeen := false
	resultsSeen := false
	for line := range strings.Lines(stdout) {
		line = strings.TrimSpace(line)
		if payload, ok := strings.CutPrefix(line, statusPrefix); ok {
			if statusSeen {
				return attemptStatus{}, fmt.Errorf("container attempt returned duplicate status markers")
			}
			parts := strings.Split(payload, ":")
			if len(parts) != 3 {
				return attemptStatus{}, fmt.Errorf("container attempt returned a malformed status marker")
			}
			if !slices.Contains([]string{"import", "create", "start", "complete"}, parts[0]) {
				return attemptStatus{}, fmt.Errorf("container attempt returned an unknown status phase")
			}
			if !slices.Contains([]string{"ok", "failed", "not_found", "killed", "timeout", "mount_too_long"}, parts[1]) {
				return attemptStatus{}, fmt.Errorf("container attempt returned an unknown status reason")
			}
			exitCode, err := strconv.Atoi(parts[2])
			if err != nil || exitCode < 0 {
				return attemptStatus{}, fmt.Errorf("container attempt returned an invalid exit code")
			}
			status.phase = parts[0]
			status.reason = parts[1]
			status.exitCode = exitCode
			statusSeen = true
			continue
		}
		if payload, ok := strings.CutPrefix(line, resultsPrefix); ok {
			if resultsSeen {
				return attemptStatus{}, fmt.Errorf("container attempt returned duplicate result markers")
			}
			if payload != "" {
				decoded, err := base64.StdEncoding.DecodeString(payload)
				if err != nil {
					return attemptStatus{}, fmt.Errorf("container attempt returned an invalid result payload")
				}
				status.resultsJSON = decoded
			}
			status.resultsPresent = true
			resultsSeen = true
			continue
		}
		if payload, ok := strings.CutPrefix(line, resultsErrorPrefix); ok {
			if resultsSeen {
				return attemptStatus{}, fmt.Errorf("container attempt returned duplicate result markers")
			}
			if payload != "too_large" {
				return attemptStatus{}, fmt.Errorf("container attempt returned an unknown result error")
			}
			status.resultsOversized = true
			resultsSeen = true
		}
	}
	if !statusSeen {
		return attemptStatus{}, fmt.Errorf("container attempt returned no status marker")
	}
	return status, nil
}

// Translate Enroot-specific phases into the stable public result vocabulary.
func classifyAttempt(status attemptStatus) RunResult {
	// Fail closed before JSON parsing when the remote size boundary rejected the file.
	if status.resultsOversized {
		return RunResult{Result: ResultFail, Category: CategoryResult, Message: oversizeResultMessage, ExitCode: status.exitCode}
	}
	// A container-produced report is authoritative over generic process status.
	if status.resultsPresent {
		var payload resultPayload
		if err := json.Unmarshal(status.resultsJSON, &payload); err != nil {
			return RunResult{Result: ResultFail, Category: CategoryResult, Message: boundDiagnostic("results.json was invalid: " + err.Error()), ExitCode: status.exitCode}
		}
		if payload.Result != ResultPass && payload.Result != ResultFail {
			return RunResult{Result: ResultFail, Category: CategoryResult, Message: "results.json contained an invalid result", ExitCode: status.exitCode}
		}
		if !validResultCategory(payload.Category) {
			return RunResult{Result: ResultFail, Category: CategoryResult, Message: "results.json contained an invalid category", ExitCode: status.exitCode}
		}
		// Preserve the observed process status when results.json omits exit_code,
		// while allowing an explicit zero to remain authoritative.
		exitCode := status.exitCode
		if payload.ExitCode != nil && *payload.ExitCode < 0 {
			return RunResult{Result: ResultFail, Category: CategoryResult, Message: "results.json contained an invalid exit code", ExitCode: status.exitCode}
		}
		if payload.ExitCode != nil {
			exitCode = *payload.ExitCode
		}
		category := payload.Category
		if category == "" && payload.Result == ResultPass {
			category = CategorySuccess
		}
		return RunResult{
			Result:             payload.Result,
			Category:           category,
			Message:            boundDiagnostic(payload.Message),
			Retryable:          payload.Retryable,
			ExitCode:           exitCode,
			executionRetryable: payload.Retryable,
		}
	}
	// Synthesize success only when clean completion produced no report at all.
	if status.phase == "complete" && status.exitCode == 0 {
		return RunResult{Result: ResultPass, Category: CategorySuccess}
	}
	// Preserve preparation-specific diagnostics before falling back to a generic
	// execution failure.
	result := RunResult{Result: ResultFail, ExitCode: status.exitCode}
	switch {
	case status.phase == "import" && status.reason == "not_found":
		result.Category = CategoryImageImport
		result.Message = "container image was not found"
	case status.phase == "import" && status.reason == "timeout":
		result.Category = CategoryTimeout
		result.Message = "container image import timed out"
		result.Retryable = true
	case status.phase == "import" && status.reason == "killed":
		result.Category = CategoryImageImport
		result.Message = "container image import was killed"
	case status.phase == "import":
		result.Category = CategoryImageImport
		result.Message = "container image import failed"
		result.Retryable = true
	case status.phase == "create" && status.reason == "timeout":
		result.Category = CategoryTimeout
		result.Message = "container creation timed out"
		result.Retryable = true
	case status.phase == "create" && status.reason == "killed":
		result.Category = CategoryContainerCreate
		result.Message = "container creation was killed"
		result.Retryable = true
	case status.phase == "create":
		result.Category = CategoryContainerCreate
		result.Message = "container creation failed"
		result.Retryable = true
	case status.phase == "start" && status.reason == "mount_too_long":
		result.Category = CategoryExecution
		result.Message = "container mount argument exceeds 4094 bytes"
	case status.phase == "start" && (status.reason == "timeout" || status.exitCode == 124):
		result.Category = CategoryTimeout
		result.Message = "container execution timed out"
		result.Retryable = true
	default:
		result.Category = CategoryExecution
		result.Message = fmt.Sprintf("container command exited with code %d", status.exitCode)
	}
	return result
}

// Detect overflow before related timeout budgets are serialized into the shell protocol.
func addDurations(first, second time.Duration, name string) (time.Duration, error) {
	const maximumDuration = time.Duration(1<<63 - 1)
	if second < 0 || first > maximumDuration-second {
		return 0, fmt.Errorf("%s exceeds duration limit", name)
	}
	return first + second, nil
}

// Round upward so whole-second shell timeouts never shorten the caller's duration.
func normalizeDuration(duration time.Duration, name string) (time.Duration, error) {
	if duration < time.Second {
		return time.Second, nil
	}
	remainder := duration % time.Second
	if remainder == 0 {
		return duration, nil
	}
	return addDurations(duration, time.Second-remainder, name)
}
