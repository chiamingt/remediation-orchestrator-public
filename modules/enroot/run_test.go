// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type recordingCommandExecutor struct {
	commands  []command.ExecuteCommandArgs
	results   []*command.ExecuteCommandResult
	errors    []error
	onExecute func(index int)
}

func (e *recordingCommandExecutor) ExecuteCommand(_ workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	e.commands = append(e.commands, args)
	index := len(e.commands) - 1
	if e.onExecute != nil {
		e.onExecute(index)
	}
	if index < len(e.errors) && e.errors[index] != nil {
		return nil, e.errors[index]
	}
	if index < len(e.results) {
		return e.results[index], nil
	}
	return &command.ExecuteCommandResult{}, nil
}

type recordingDirectoryUploader struct {
	requests []filetransfer.UploadDirectoryArgs
	err      error
}

type recordingWorkflowLogger struct {
	warnings []recordedWorkflowLog
}

type recordedWorkflowLog struct {
	message string
	fields  []interface{}
}

type timedRunResult struct {
	Result  RunResult
	Elapsed time.Duration
}

func (*recordingWorkflowLogger) Debug(string, ...interface{}) {}
func (*recordingWorkflowLogger) Info(string, ...interface{})  {}
func (l *recordingWorkflowLogger) Warn(message string, fields ...interface{}) {
	l.warnings = append(l.warnings, recordedWorkflowLog{message: message, fields: fields})
}
func (*recordingWorkflowLogger) Error(string, ...interface{}) {}

func (u *recordingDirectoryUploader) UploadDirectory(_ workflow.Context, args filetransfer.UploadDirectoryArgs) error {
	u.requests = append(u.requests, args)
	return u.err
}

func mustNewTestModule(t *testing.T, executor *recordingCommandExecutor, uploader directoryUploader) *Module {
	t.Helper()
	module, err := NewModule(&ModuleConfig{}, executor, uploader)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	return module
}

func runTestWorkflow(t *testing.T, module *Module, request RunRequest, logger *recordingWorkflowLogger) (RunResult, error) {
	t.Helper()
	suite := &testsuite.WorkflowTestSuite{}
	if logger != nil {
		suite.SetLogger(logger)
	}
	environment := suite.NewTestWorkflowEnvironment()
	environment.ExecuteWorkflow(func(ctx workflow.Context) (RunResult, error) {
		return module.Run(ctx, request)
	})
	if err := environment.GetWorkflowError(); err != nil {
		return RunResult{}, err
	}
	var result RunResult
	if err := environment.GetWorkflowResult(&result); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	return result, nil
}

func retryableFailureCommand(t *testing.T, category string) *command.ExecuteCommandResult {
	t.Helper()
	exitCode := 17
	payload, err := json.Marshal(resultPayload{
		Result:    ResultFail,
		Category:  category,
		Message:   "retryable workload failure",
		Retryable: true,
		ExitCode:  &exitCode,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &command.ExecuteCommandResult{
		Stdout: statusPrefix + "start:failed:17\n" + resultsPrefix + base64.StdEncoding.EncodeToString(payload) + "\n",
	}
}

func TestRunDefaultsOutputRootForGoCallers(t *testing.T) {
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{
		{Stdout: statusPrefix + "complete:ok:0\n"},
		{ExitCode: 0},
	}}
	request := validRunRequest()
	request.OutputRoot = ""
	if _, err := runTestWorkflow(t, mustNewTestModule(t, executor, nil), request, nil); err != nil {
		t.Fatalf("Run() workflow error = %v", err)
	}
	if len(executor.commands) != 2 {
		t.Fatalf("ExecuteCommand() calls = %d, want attempt then cleanup", len(executor.commands))
	}
	squashPath := executor.commands[0].Environment["MAESTRO_CONTAINER_SQUASH_PATH"]
	if !strings.HasPrefix(squashPath, "/tmp/maestro-container-runs/run-") || !strings.HasSuffix(squashPath, "/image.sqsh") {
		t.Fatalf("squash path = %q, want default output root", squashPath)
	}
	logDirectory := executor.commands[0].Environment["MAESTRO_CONTAINER_LOG_DIRECTORY"]
	if !strings.HasPrefix(logDirectory, "/tmp/maestro-container-runs/run-") || !strings.HasSuffix(logDirectory, "/logs/attempt-1") {
		t.Fatalf("log directory = %q, want default output root", logDirectory)
	}
}

func TestRunRejectsTimeoutBeyondExecutorBudgetBeforeExecution(t *testing.T) {
	executor := &recordingCommandExecutor{}
	request := validRunRequest()
	request.Timeout = maxAttemptCommandTimeout
	request.RetryPolicy.MaximumAttempts = 3
	_, err := runTestWorkflow(t, mustNewTestModule(t, executor, nil), request, nil)
	if err == nil || !strings.Contains(err.Error(), "executor limit") || strings.Contains(err.Error(), "container attempt") {
		t.Fatalf("Run() error = %v, want terminal validation error before attempts", err)
	}
	if len(executor.commands) != 0 {
		t.Fatalf("ExecuteCommand() calls = %d, want validation before execution", len(executor.commands))
	}
}

func TestRunPreservesNestedRetryPolicy(t *testing.T) {
	success := &command.ExecuteCommandResult{Stdout: statusPrefix + "complete:ok:0\n"}
	nestedPolicy := RetryPolicy{
		MaximumAttempts:     2,
		InitialInterval:     15 * time.Minute,
		BackoffFactor:       2,
		RetryableCategories: []string{"INFRA_*"},
		Execution: ExecutionRetryPolicy{
			MaximumAttempts: 4,
			Interval:        30 * time.Second,
		},
	}
	tests := []struct {
		name                  string
		results               []*command.ExecuteCommandResult
		errors                []error
		policy                RetryPolicy
		wantResult            string
		wantCategory          string
		wantAttemptCategories []string
		wantElapsed           time.Duration
	}{
		{
			name:                  "transport failure skips remaining immediate executions",
			results:               []*command.ExecuteCommandResult{nil, success},
			errors:                []error{errors.New("temporary transport failure")},
			policy:                nestedPolicy,
			wantResult:            ResultPass,
			wantCategory:          CategorySuccess,
			wantAttemptCategories: []string{CategoryTransport, CategorySuccess},
			wantElapsed:           15 * time.Minute,
		},
		{
			name:                  "unselected result exhausts only immediate executions",
			results:               []*command.ExecuteCommandResult{retryableFailureCommand(t, "EUD"), retryableFailureCommand(t, "EUD"), retryableFailureCommand(t, "EUD"), retryableFailureCommand(t, "EUD")},
			policy:                nestedPolicy,
			wantResult:            ResultFail,
			wantCategory:          "EUD",
			wantAttemptCategories: []string{"EUD", "EUD", "EUD", "EUD"},
			wantElapsed:           90 * time.Second,
		},
		{
			name:                  "selected result starts an outer group after immediate executions",
			results:               []*command.ExecuteCommandResult{retryableFailureCommand(t, "INFRA_TEST"), retryableFailureCommand(t, "INFRA_TEST"), retryableFailureCommand(t, "INFRA_TEST"), retryableFailureCommand(t, "INFRA_TEST"), success},
			policy:                nestedPolicy,
			wantResult:            ResultPass,
			wantCategory:          CategorySuccess,
			wantAttemptCategories: []string{"INFRA_TEST", "INFRA_TEST", "INFRA_TEST", "INFRA_TEST", CategorySuccess},
			wantElapsed:           16*time.Minute + 30*time.Second,
		},
		{
			name:                  "zero execution policy defaults to one execution",
			results:               []*command.ExecuteCommandResult{retryableFailureCommand(t, "INFRA_TEST"), success},
			policy:                RetryPolicy{MaximumAttempts: 2, InitialInterval: 15 * time.Minute, BackoffFactor: 2, RetryableCategories: []string{"INFRA_*"}},
			wantResult:            ResultPass,
			wantCategory:          CategorySuccess,
			wantAttemptCategories: []string{"INFRA_TEST", CategorySuccess},
			wantElapsed:           15 * time.Minute,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			executor := &recordingCommandExecutor{
				results: append(test.results, &command.ExecuteCommandResult{ExitCode: 0}),
				errors:  test.errors,
			}
			module := mustNewTestModule(t, executor, nil)
			suite := &testsuite.WorkflowTestSuite{}
			environment := suite.NewTestWorkflowEnvironment()
			environment.ExecuteWorkflow(func(ctx workflow.Context) (timedRunResult, error) {
				started := workflow.Now(ctx)
				request := validRunRequest()
				request.RetryPolicy = test.policy
				result, runErr := module.Run(ctx, request)
				return timedRunResult{Result: result, Elapsed: workflow.Now(ctx).Sub(started)}, runErr
			})
			if err := environment.GetWorkflowError(); err != nil {
				t.Fatalf("Run() workflow error = %v", err)
			}
			var got timedRunResult
			if err := environment.GetWorkflowResult(&got); err != nil {
				t.Fatalf("GetWorkflowResult() error = %v", err)
			}
			if got.Result.Result != test.wantResult || got.Result.Category != test.wantCategory {
				t.Fatalf("Run() result = %#v, want %s/%s", got.Result, test.wantResult, test.wantCategory)
			}
			if got.Elapsed != test.wantElapsed {
				t.Fatalf("Run() elapsed = %s, want %s", got.Elapsed, test.wantElapsed)
			}
			if len(got.Result.Attempts) != len(test.wantAttemptCategories) {
				t.Fatalf("Run() attempts = %#v, want %d", got.Result.Attempts, len(test.wantAttemptCategories))
			}
			for index, category := range test.wantAttemptCategories {
				attempt := got.Result.Attempts[index]
				if attempt.Number != uint(index+1) || attempt.Category != category {
					t.Fatalf("Run() attempt %d = %#v, want number %d category %q", index+1, attempt, index+1, category)
				}
				logDirectory := executor.commands[index].Environment["MAESTRO_CONTAINER_LOG_DIRECTORY"]
				if !strings.HasSuffix(logDirectory, fmt.Sprintf("/logs/attempt-%d", index+1)) {
					t.Fatalf("attempt %d log directory = %q", index+1, logDirectory)
				}
			}
			if len(executor.commands) != len(test.wantAttemptCategories)+1 {
				t.Fatalf("ExecuteCommand() calls = %d, want attempts then cleanup", len(executor.commands))
			}
		})
	}
}

func TestRunSnapshotsImportTimeoutPolicyAcrossRetries(t *testing.T) {
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{
		retryableFailureCommand(t, "caller"),
		{Stdout: statusPrefix + "complete:ok:0\n"},
		{ExitCode: 0},
	}}
	module := mustNewTestModule(t, executor, nil)
	executor.onExecute = func(index int) {
		if index == 0 {
			module.imageImportTimeout = time.Second
			module.importRetryAllowance = 2 * time.Second
		}
	}
	request := validRunRequest()
	request.RetryPolicy = RetryPolicy{
		MaximumAttempts:     2,
		RetryableCategories: []string{"caller"},
	}
	result, err := runTestWorkflow(t, module, request, nil)
	if err != nil {
		t.Fatalf("Run() workflow error = %v", err)
	}
	if result.Result != ResultPass || len(executor.commands) != 3 {
		t.Fatalf("Run() result = %#v, commands = %d, want PASS with two attempts and cleanup", result, len(executor.commands))
	}
	for index := range 2 {
		environment := executor.commands[index].Environment
		if environment["MAESTRO_IMPORT_TIMEOUT_SECONDS"] != "600" || environment["MAESTRO_IMPORT_MAX_DURATION_SECONDS"] != "1200" {
			t.Fatalf("attempt %d import budgets = %q/%q, want snapshotted 600/1200", index+1, environment["MAESTRO_IMPORT_TIMEOUT_SECONDS"], environment["MAESTRO_IMPORT_MAX_DURATION_SECONDS"])
		}
	}
}

func TestShouldRetryMatchesCallerSelectedCategories(t *testing.T) {
	tests := []struct {
		name       string
		result     RunResult
		categories []string
		want       bool
	}{
		{name: "prefix", result: RunResult{Result: ResultFail, Category: "INFRA_TEST", Retryable: true}, categories: []string{"INFRA_*"}, want: true},
		{name: "exact", result: RunResult{Result: ResultFail, Category: "EUD", Retryable: true}, categories: []string{"EUD"}, want: true},
		{name: "all", result: RunResult{Result: ResultFail, Category: "EUD", Retryable: true}, categories: []string{"*"}, want: true},
		{name: "unselected", result: RunResult{Result: ResultFail, Category: "EUD", Retryable: true}, categories: []string{"INFRA_*"}},
		{name: "producer declined", result: RunResult{Result: ResultFail, Category: "INFRA_TEST"}, categories: []string{"INFRA_*"}},
		{name: "pass", result: RunResult{Result: ResultPass, Category: "INFRA_TEST", Retryable: true}, categories: []string{"INFRA_*"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			policy := RetryPolicy{RetryableCategories: test.categories}
			if got := shouldRetry(test.result, policy); got != test.want {
				t.Fatalf("shouldRetry(%#v, %#v) = %t, want %t", test.result, policy, got, test.want)
			}
		})
	}
}

func TestRunLogsRetainedDirectoryAfterFinalTransportError(t *testing.T) {
	executor := &recordingCommandExecutor{errors: []error{errors.New("connection lost")}}
	logger := &recordingWorkflowLogger{}
	_, err := runTestWorkflow(t, mustNewTestModule(t, executor, nil), validRunRequest(), logger)
	if err == nil || !strings.Contains(err.Error(), "connection lost") {
		t.Fatalf("Run() workflow error = %v, want transport failure", err)
	}
	if len(executor.commands) != 1 {
		t.Fatalf("ExecuteCommand() calls = %d, want no cleanup while remote state is uncertain", len(executor.commands))
	}
	for _, warning := range logger.warnings {
		for index := 0; index+1 < len(warning.fields); index += 2 {
			if warning.fields[index] != "run_directory" {
				continue
			}
			runDirectory, ok := warning.fields[index+1].(string)
			if warning.message == "Container run retained node-local files after transport failure" && ok && strings.HasPrefix(runDirectory, "/tmp/container-tests/run-") && !strings.HasSuffix(runDirectory, "/logs") {
				return
			}
		}
	}
	t.Fatalf("workflow warnings = %#v, want retained run directory", logger.warnings)
}

func TestRunTreatsCompletedProtocolFailureAsTerminal(t *testing.T) {
	stderr := "wrapper terminated: " + strings.Repeat("x", maxDiagnosticBytes*2)
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{
		{ExitCode: 143, Stderr: stderr},
		{ExitCode: 0},
	}}
	request := validRunRequest()
	request.RetryPolicy.MaximumAttempts = 3
	result, err := runTestWorkflow(t, mustNewTestModule(t, executor, nil), request, nil)
	if err != nil {
		t.Fatalf("Run() workflow error = %v", err)
	}
	if result.Result != ResultFail || result.Category != CategoryTransport || result.Retryable || result.ExitCode != 143 {
		t.Fatalf("Run() result = %#v, want terminal protocol failure", result)
	}
	if !strings.Contains(result.Message, "exit code 143") || !strings.Contains(result.Message, "wrapper terminated") {
		t.Fatalf("Run() message = %q, want exit code and stderr", result.Message)
	}
	if len(result.Message) > maxDiagnosticBytes {
		t.Fatalf("Run() message length = %d, want at most %d", len(result.Message), maxDiagnosticBytes)
	}
	if len(result.Attempts) != 1 || result.Attempts[0].ExitCode != 143 || result.Attempts[0].Retryable {
		t.Fatalf("Run() attempts = %#v, want one terminal attempt", result.Attempts)
	}
	if len(executor.commands) != 2 {
		t.Fatalf("ExecuteCommand() calls = %d, want one attempt then cleanup", len(executor.commands))
	}
}

func TestNextRetryDelayCapsOverflow(t *testing.T) {
	const maximumDuration = time.Duration(1<<63 - 1)
	tests := []struct {
		name   string
		delay  time.Duration
		factor float64
		want   time.Duration
	}{
		{name: "ordinary", delay: 2 * time.Second, factor: 1.5, want: 3 * time.Second},
		{name: "overflow", delay: maximumDuration/2 + 1, factor: 2, want: maximumDuration},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := nextRetryDelay(test.delay, test.factor); got != test.want {
				t.Fatalf("nextRetryDelay(%s, %g) = %s, want %s", test.delay, test.factor, got, test.want)
			}
		})
	}
}

func TestEnrootRunStarlarkBinding(t *testing.T) {
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{
		retryableFailureCommand(t, "INFRA_TEST"),
		{Stdout: statusPrefix + "complete:ok:0\n"},
		{ExitCode: 0},
	}}
	module := mustNewTestModule(t, executor, nil)
	modules := scriptrt.NewModules(scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
		module.Doc(),
		func(session *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
			return module.ToStarDict(session, logger)
		},
		module.StarTypes()...,
	)))
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
	return enroot.run(
		"node-1",
		"registry.example/public/image:latest",
		["/bin/check", "literal argument"],
		"1m",
        environment = {"VALUE": "literal value"},
        mounts = [
            {"source": "/host/data", "target": "", "read_only": True},
            {"source": "/host/output", "target": "/output", "read_only": False},
        ],
		registry_username_secret = "{secret:REGISTRY_USERNAME}",
		registry_password_secret = "{secret:REGISTRY_PASSWORD}",
		run_as_root = True,
		maximum_attempts = 1,
		execution_maximum_attempts = 2,
		execution_retry_interval = "30s",
        output_root = "/tmp/container-tests",
    )
`})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}

	suite := &testsuite.WorkflowTestSuite{}
	environment := suite.NewTestWorkflowEnvironment()
	environment.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("main has type %T, want *starlark.Function", mainValue)
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
		return executeErr
	})
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("enroot.run() error = %v", err)
	}
	if len(executor.commands) != 3 {
		t.Fatalf("ExecuteCommand() calls = %d, want two attempts then cleanup", len(executor.commands))
	}
	attemptEnvironment := executor.commands[0].Environment
	if attemptEnvironment["MAESTRO_CONTAINER_COMMAND_1"] != "literal argument" || attemptEnvironment["MAESTRO_CONTAINER_ENVIRONMENT_0_VALUE"] != "literal value" {
		t.Fatalf("enroot.run() command environment = %#v", attemptEnvironment)
	}
	if got := attemptEnvironment["MAESTRO_CONTAINER_MOUNT_0"]; got != "/host/data:/host/data:none:bind,x-create=auto,ro,private" {
		t.Fatalf("enroot.run() read-only mount = %q", got)
	}
	if got := attemptEnvironment["MAESTRO_CONTAINER_MOUNT_1"]; got != "/host/output:/output" {
		t.Fatalf("enroot.run() read-write mount = %q", got)
	}
	if attemptEnvironment["MAESTRO_CONTAINER_RUN_AS_ROOT"] != "true" {
		t.Fatalf("enroot.run() run-as-root control = %q", attemptEnvironment["MAESTRO_CONTAINER_RUN_AS_ROOT"])
	}
	if attemptEnvironment["MAESTRO_CONTAINER_REGISTRY_USER"] != "{secret:REGISTRY_USERNAME}" || attemptEnvironment["MAESTRO_CONTAINER_REGISTRY_PASSWORD"] != "{secret:REGISTRY_PASSWORD}" {
		t.Fatalf("enroot.run() secret registry credentials = %#v", attemptEnvironment)
	}
}

func executeEnrootStarlark(t *testing.T, module *Module, contents string) error {
	t.Helper()
	modules := scriptrt.NewModules(scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
		module.Doc(),
		func(session *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
			return module.ToStarDict(session, logger)
		},
		module.StarTypes()...,
	)))
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: contents})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	environment.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("main has type %T, want *starlark.Function", mainValue)
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
		return executeErr
	})
	return environment.GetWorkflowError()
}

func TestEnrootRunStarlarkBindingSupportsLiteralRegistryUsername(t *testing.T) {
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{
		{Stdout: statusPrefix + "complete:ok:0\n"},
		{ExitCode: 0},
	}}
	err := executeEnrootStarlark(t, mustNewTestModule(t, executor, nil), `
def main():
    return enroot.run(
        "node-1",
        "registry.example/public/image:latest",
        ["/bin/check"],
        "1m",
        registry_password_secret = "{secret:REGISTRY_PASSWORD}",
        output_root = "/tmp/container-tests",
        registry_username = "literal-user",
    )
`)
	if err != nil {
		t.Fatalf("enroot.run() error = %v", err)
	}
	if len(executor.commands) == 0 {
		t.Fatal("enroot.run() dispatched no command")
	}
	attemptEnvironment := executor.commands[0].Environment
	if attemptEnvironment["MAESTRO_CONTAINER_REGISTRY_USER"] != "literal-user" {
		t.Fatalf("enroot.run() registry username = %q, want literal value", attemptEnvironment["MAESTRO_CONTAINER_REGISTRY_USER"])
	}
	if attemptEnvironment["MAESTRO_CONTAINER_REGISTRY_PASSWORD"] != "{secret:REGISTRY_PASSWORD}" {
		t.Fatalf("enroot.run() registry password = %q, want secret placeholder", attemptEnvironment["MAESTRO_CONTAINER_REGISTRY_PASSWORD"])
	}
}

func TestEnrootRunStarlarkBindingValidatesLiteralRegistryCredentials(t *testing.T) {
	tests := []struct {
		name     string
		keywords string
		want     string
	}{
		{
			name: "literal and secret usernames are mutually exclusive",
			keywords: `
        registry_username = "literal-user",
        registry_username_secret = "{secret:REGISTRY_USERNAME}",
        registry_password_secret = "{secret:REGISTRY_PASSWORD}",`,
			want: "mutually exclusive",
		},
		{
			name: "literal username requires password",
			keywords: `
        registry_username = "literal-user",`,
			want: "password",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := executeEnrootStarlark(t, mustNewTestModule(t, &recordingCommandExecutor{}, nil), fmt.Sprintf(`
def main():
    return enroot.run(
        "node-1",
        "registry.example/public/image:latest",
        ["/bin/check"],
        "1m",
        output_root = "/tmp/container-tests",%s
    )
`, test.keywords))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("enroot.run() error = %v, want containing %q", err, test.want)
			}
		})
	}
}
