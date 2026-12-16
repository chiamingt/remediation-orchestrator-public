// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAttemptCommandArgsPreservesOpaqueValuesAndMountOrder(t *testing.T) {
	module := &Module{imageImportTimeout: 20 * time.Minute, importRetryAllowance: 5 * time.Minute}
	request := validRunRequest()
	request.ImageRef = "registry.example:5000/public/image:latest"
	request.Command = []string{"/bin/check", "literal argument", "$(touch should-not-run)"}
	request.RunAsRoot = true
	request.Environment = map[string]string{"ZED": "last", "ALPHA": "first\n"}
	request.Mounts = []Mount{
		{Source: "/parent", Target: "/data"},
		{Source: "/child", Target: "/data/child", ReadOnly: true},
	}
	request.RegistryCredentials = &RegistryCredentials{
		Username: SecretReference{Placeholder: "{secret:USERNAME}"},
		Password: SecretReference{Placeholder: "{secret:PASSWORD}"},
	}
	args, err := module.attemptCommandArgs(request, runPaths{
		containerName: "maestro-0123456789abcdef",
		logDirectory:  "/tmp/runs/run-0123456789abcdef/logs",
		squashPath:    "/tmp/runs/run-0123456789abcdef/image.sqsh",
	}, 2, attemptTimeoutPolicy{ImageImportTimeout: module.imageImportTimeout, ImportRetryAllowance: module.importRetryAllowance})
	if err != nil {
		t.Fatalf("attemptCommandArgs() error = %v", err)
	}
	if args.Environment["MAESTRO_IMPORT_TIMEOUT_SECONDS"] != "1200" || args.Environment["MAESTRO_IMPORT_MAX_DURATION_SECONDS"] != "1500" {
		t.Fatalf("import budgets = %q/%q", args.Environment["MAESTRO_IMPORT_TIMEOUT_SECONDS"], args.Environment["MAESTRO_IMPORT_MAX_DURATION_SECONDS"])
	}
	if args.Environment["MAESTRO_CONTAINER_LOG_DIRECTORY"] != "/tmp/runs/run-0123456789abcdef/logs/attempt-2" {
		t.Fatalf("attempt log path = %q", args.Environment["MAESTRO_CONTAINER_LOG_DIRECTORY"])
	}
	gotCommand := []string{
		args.Environment["MAESTRO_CONTAINER_COMMAND_0"],
		args.Environment["MAESTRO_CONTAINER_COMMAND_1"],
		args.Environment["MAESTRO_CONTAINER_COMMAND_2"],
	}
	if !reflect.DeepEqual(gotCommand, request.Command) {
		t.Fatalf("command slots = %#v, want %#v", gotCommand, request.Command)
	}
	if args.Environment["MAESTRO_CONTAINER_ENVIRONMENT_0_NAME"] != "ALPHA" || args.Environment["MAESTRO_CONTAINER_ENVIRONMENT_1_NAME"] != "ZED" {
		t.Fatalf("environment order = %q, %q", args.Environment["MAESTRO_CONTAINER_ENVIRONMENT_0_NAME"], args.Environment["MAESTRO_CONTAINER_ENVIRONMENT_1_NAME"])
	}
	if got := args.Environment["MAESTRO_CONTAINER_MOUNT_0"]; got != "/parent:/data" {
		t.Fatalf("first mount = %q", got)
	}
	if got := args.Environment["MAESTRO_CONTAINER_MOUNT_1"]; got != "/child:/data/child:none:bind,x-create=auto,ro,private" {
		t.Fatalf("second mount = %q", got)
	}
	if args.Environment["MAESTRO_CONTAINER_REGISTRY_HOST"] != "registry.example" {
		t.Fatalf("registry host = %q", args.Environment["MAESTRO_CONTAINER_REGISTRY_HOST"])
	}
	if args.Environment["MAESTRO_CONTAINER_IMAGE"] != "docker://registry.example:5000/public/image:latest" {
		t.Fatalf("container image = %q, want registry port preserved", args.Environment["MAESTRO_CONTAINER_IMAGE"])
	}
	if args.Environment["MAESTRO_CONTAINER_RUN_AS_ROOT"] != "true" {
		t.Fatalf("run-as-root control = %q", args.Environment["MAESTRO_CONTAINER_RUN_AS_ROOT"])
	}
}

func TestParseAndClassifyAttemptOutput(t *testing.T) {
	status, err := parseAttemptOutput("ignored output\n" + retryableFailureCommand(t, "caller_category").Stdout)
	if err != nil {
		t.Fatalf("parseAttemptOutput() error = %v", err)
	}
	result := classifyAttempt(status)
	if result.Result != ResultFail || result.Category != "caller_category" || !result.Retryable || result.ExitCode != 17 {
		t.Fatalf("classifyAttempt() = %#v", result)
	}
}

func TestClassifyAttemptDistinguishesOmittedAndZeroExitCode(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		want    int
	}{
		{name: "omitted uses process exit", payload: `{"result":"FAIL","category":"caller"}`, want: 17},
		{name: "explicit zero remains zero", payload: `{"result":"FAIL","category":"caller","exit_code":0}`, want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := classifyAttempt(attemptStatus{
				phase:          "start",
				reason:         "failed",
				exitCode:       17,
				resultsJSON:    []byte(test.payload),
				resultsPresent: true,
			})
			if result.ExitCode != test.want {
				t.Fatalf("classifyAttempt() exit code = %d, want %d", result.ExitCode, test.want)
			}
		})
	}
}

func TestClassifyAttemptRejectsInvalidResultMetadata(t *testing.T) {
	tests := []struct {
		name     string
		category string
		exitCode int
		want     string
	}{
		{name: "oversized category", category: strings.Repeat("x", maxResultCategoryBytes+1), exitCode: 1, want: "category"},
		{name: "invalid category token", category: "caller category", exitCode: 1, want: "category"},
		{name: "negative exit code", category: "caller_category", exitCode: -1, want: "exit code"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			exitCode := test.exitCode
			payload, err := json.Marshal(resultPayload{
				Result:   ResultFail,
				Category: test.category,
				ExitCode: &exitCode,
			})
			if err != nil {
				t.Fatal(err)
			}
			result := classifyAttempt(attemptStatus{
				phase:          "start",
				reason:         "failed",
				exitCode:       17,
				resultsJSON:    payload,
				resultsPresent: true,
			})
			if result.Result != ResultFail || result.Category != CategoryResult || !strings.Contains(result.Message, test.want) || result.ExitCode != 17 {
				t.Fatalf("classifyAttempt() = %#v, want result metadata failure containing %q", result, test.want)
			}
		})
	}
}

func TestClassifyAttemptRetryEligibility(t *testing.T) {
	status := func(phase, reason string, exitCode int) attemptStatus {
		return attemptStatus{phase: phase, reason: reason, exitCode: exitCode}
	}
	tests := []struct {
		name          string
		status        attemptStatus
		categories    []string
		wantCategory  string
		wantRetryable bool
		wantExecution bool
		wantOuter     bool
	}{
		{
			name:          "producer result retains inner and outer eligibility",
			status:        attemptStatus{phase: "start", reason: "failed", exitCode: 17, resultsJSON: []byte(`{"result":"FAIL","category":"caller","retryable":true}`), resultsPresent: true},
			categories:    []string{"caller"},
			wantCategory:  "caller",
			wantRetryable: true,
			wantExecution: true,
			wantOuter:     true,
		},
		{name: "import failure is eligible when selected", status: status("import", "failed", 65), categories: []string{CategoryImageImport}, wantCategory: CategoryImageImport, wantRetryable: true, wantOuter: true},
		{name: "eligible import failure is terminal when unselected", status: status("import", "failed", 65), categories: []string{CategoryTimeout}, wantCategory: CategoryImageImport, wantRetryable: true},
		{name: "import timeout is eligible when selected", status: status("import", "timeout", 124), categories: []string{CategoryTimeout}, wantCategory: CategoryTimeout, wantRetryable: true, wantOuter: true},
		{name: "create failure is eligible when selected", status: status("create", "failed", 34), categories: []string{CategoryContainerCreate}, wantCategory: CategoryContainerCreate, wantRetryable: true, wantOuter: true},
		{name: "create timeout is eligible when selected", status: status("create", "timeout", 124), categories: []string{CategoryTimeout}, wantCategory: CategoryTimeout, wantRetryable: true, wantOuter: true},
		{name: "killed create is eligible when selected", status: status("create", "killed", 137), categories: []string{CategoryContainerCreate}, wantCategory: CategoryContainerCreate, wantRetryable: true, wantOuter: true},
		{name: "start timeout is eligible when selected", status: status("start", "timeout", 124), categories: []string{CategoryTimeout}, wantCategory: CategoryTimeout, wantRetryable: true, wantOuter: true},
		{name: "not found remains terminal when selected", status: status("import", "not_found", 44), categories: []string{CategoryImageImport}, wantCategory: CategoryImageImport},
		{name: "killed import remains terminal when selected", status: status("import", "killed", 137), categories: []string{CategoryImageImport}, wantCategory: CategoryImageImport},
		{name: "ordinary execution failure remains terminal when selected", status: status("start", "failed", 17), categories: []string{CategoryExecution}, wantCategory: CategoryExecution},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := classifyAttempt(test.status)
			if result.Category != test.wantCategory || result.Retryable != test.wantRetryable {
				t.Fatalf("classifyAttempt() = %#v, want category %q retryable %t", result, test.wantCategory, test.wantRetryable)
			}
			if got := shouldRetryExecution(result); got != test.wantExecution {
				t.Fatalf("shouldRetryExecution() = %t, want %t", got, test.wantExecution)
			}
			if got := shouldRetry(result, RetryPolicy{RetryableCategories: test.categories}); got != test.wantOuter {
				t.Fatalf("shouldRetry() = %t, want %t", got, test.wantOuter)
			}
		})
	}
}

func TestParseAttemptOutputFailsClosed(t *testing.T) {
	tests := []struct {
		name   string
		stdout string
		want   string
	}{
		{name: "missing", stdout: "ordinary output", want: "no status"},
		{name: "duplicate status", stdout: statusPrefix + "complete:ok:0\n" + statusPrefix + "complete:ok:0\n", want: "duplicate status"},
		{name: "unknown phase", stdout: statusPrefix + "other:ok:0\n", want: "unknown status phase"},
		{name: "invalid base64", stdout: statusPrefix + "complete:ok:0\n" + resultsPrefix + "%%%\n", want: "invalid result payload"},
		{name: "duplicate result", stdout: statusPrefix + "complete:ok:0\n" + resultsPrefix + "\n" + resultsErrorPrefix + "too_large\n", want: "duplicate result"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseAttemptOutput(test.stdout)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("parseAttemptOutput() error = %v, want containing %q", err, test.want)
			}
		})
	}
}
