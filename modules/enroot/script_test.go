// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type attemptScriptFixture struct {
	args             map[string]string
	script           string
	binDirectory     string
	capturePath      string
	credentialsPath  string
	markerPath       string
	stdinCapturePath string
}

const passthroughTimeoutScript = `#!/bin/bash
set -euo pipefail
while [[ $# -gt 0 ]]; do
	case "$1" in
	--signal=*|--kill-after=*) shift ;;
	*s) shift; break ;;
	*) break ;;
	esac
done
exec "$@"
`

const recordingSudoScript = `#!/bin/bash
set -euo pipefail
{
	printf 'SUDO'
	for argument in "$@"; do printf '\t%s' "$argument"; done
	printf '\n'
} >>"$FAKE_ENROOT_CAPTURE"
while [[ "${1:-}" == --* ]]; do
	shift
done
command="${1:?}"
shift
if [[ "$command" == "enroot" && "${1:-}" == "remove" ]]; then
	if [[ -n "${MAESTRO_CONTAINER_REGISTRY_USER+x}" ||
		-n "${MAESTRO_CONTAINER_REGISTRY_PASSWORD+x}" ||
		-n "${ENROOT_CONFIG_PATH+x}" ]]; then
		printf 'SENSITIVE_ENV\n' >>"$FAKE_ENROOT_CAPTURE"
		exit 75
	fi
fi
if [[ "$command" == "dd" ]]; then
	for argument in "$@"; do
		case "$argument" in
		if=*) chmod u+r "${argument#if=}" ;;
		esac
	done
fi
exec env -i \
	PATH="$PATH" \
	ENROOT_ALLOW_SUPERUSER="${ENROOT_ALLOW_SUPERUSER:-}" \
	FAKE_CREDENTIALS_PATH="${FAKE_CREDENTIALS_PATH:-}" \
	FAKE_ENROOT_CAPTURE="$FAKE_ENROOT_CAPTURE" \
	FAKE_ENROOT_STDIN_CAPTURE="${FAKE_ENROOT_STDIN_CAPTURE:-}" \
	FAKE_REQUIRE_SUPERUSER="${FAKE_REQUIRE_SUPERUSER:-}" \
	FAKE_ROOT_OUTPUT_LOCKED="${FAKE_ROOT_OUTPUT_LOCKED:-}" \
	"$command" "$@"
`

func writeTestExecutable(t *testing.T, directory, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(directory, name), []byte(contents), 0o700); err != nil {
		t.Fatal(err)
	}
}

func newAttemptScriptFixture(t *testing.T) attemptScriptFixture {
	t.Helper()
	root := t.TempDir()
	binDirectory := filepath.Join(root, "bin")
	if err := os.Mkdir(binDirectory, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTestExecutable(t, binDirectory, "timeout", passthroughTimeoutScript)
	writeTestExecutable(t, binDirectory, "dd", `#!/bin/bash
set -euo pipefail
input=""
for argument in "$@"; do
	case "$argument" in
		if=*) input="${argument#if=}" ;;
		count=1048577|iflag=nofollow,count_bytes|status=none) ;;
		*) exit 64 ;;
	esac
done
[[ -n "$input" && ! -L "$input" ]] || exit 1
exec /usr/bin/head -c 1048577 "$input"
`)
	writeTestExecutable(t, binDirectory, "mv", `#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "-T" ]]; then
	shift
	[[ "${1:-}" == "--" ]] && shift
fi
exec /bin/mv "$@"
`)
	writeTestExecutable(t, binDirectory, "sudo", recordingSudoScript)
	writeTestExecutable(t, binDirectory, "enroot", `#!/bin/bash
set -euo pipefail
{
	printf 'CALL'
	for argument in "$@"; do printf '\t%s' "$argument"; done
	printf '\n'
} >>"$FAKE_ENROOT_CAPTURE"
if [[ -n "${FAKE_ENROOT_STDIN_CAPTURE:-}" ]]; then
	cat >>"$FAKE_ENROOT_STDIN_CAPTURE"
fi
case "${1:-}" in
	remove)
		[[ -z "${MAESTRO_CONTAINER_REGISTRY_USER+x}" ]]
		[[ -z "${MAESTRO_CONTAINER_REGISTRY_PASSWORD+x}" ]]
		[[ -z "${ENROOT_CONFIG_PATH+x}" ]]
		exit 0
		;;
	import)
		printf 'IMPORT_ENV\t%s\t%s\t%s\n' \
			"${ENROOT_CONNECT_TIMEOUT:-}" \
			"${ENROOT_TRANSFER_RETRIES:-}" \
			"${ENROOT_TRANSFER_TIMEOUT:-}" >>"$FAKE_ENROOT_CAPTURE"
		credentials_path="${ENROOT_CONFIG_PATH:-}/.credentials"
		[[ -f "$credentials_path" ]] || exit 65
		[[ "$(<"$credentials_path")" == "machine registry.example login test-user password test-password" ]] || exit 66
		printf 'squash' >"$3"
		;;
	create)
		if [[ -n "${FAKE_REQUIRE_SUPERUSER:-}" ]]; then
			[[ "${ENROOT_ALLOW_SUPERUSER:-}" == "y" ]]
		fi
		[[ -z "${MAESTRO_CONTAINER_REGISTRY_USER+x}" ]]
		[[ -z "${MAESTRO_CONTAINER_REGISTRY_PASSWORD+x}" ]]
		[[ -z "${ENROOT_CONFIG_PATH+x}" ]]
		[[ ! -e "$FAKE_CREDENTIALS_PATH" ]]
		printf 'credentials-cleared\n' >>"$FAKE_ENROOT_CAPTURE"
		;;
	start)
		logs=""
		for argument in "$@"; do
			if [[ "$argument" == *:/logs ]]; then logs="${argument%:/logs}"; fi
		done
		if [[ -n "${FAKE_RESULT_SYMLINK_TARGET:-}" ]]; then
			ln -s "$FAKE_RESULT_SYMLINK_TARGET" "$logs/results.json"
		else
			printf '{"result":"PASS","category":"caller","message":"ok"}' >"$logs/results.json"
			if [[ -n "${FAKE_ROOT_OUTPUT_LOCKED:-}" ]]; then
				chmod 000 "$logs/results.json"
			fi
		fi
		;;
	*) exit 64 ;;
esac
`)

	module := &Module{imageImportTimeout: time.Minute, importRetryAllowance: time.Minute}
	request := validRunRequest()
	markerPath := filepath.Join(root, "should-not-run")
	literalMarker := "$(touch " + markerPath + ")"
	request.Command = []string{"/bin/check", "literal argument", literalMarker}
	request.Environment = map[string]string{"VALUE": literalMarker + "\ntrailing newline\n"}
	request.Mounts = []Mount{{Source: "/host/data", Target: "/container/data", ReadOnly: true}}
	request.RegistryCredentials = &RegistryCredentials{
		Username: SecretReference{Placeholder: "{secret:USERNAME}"},
		Password: SecretReference{Placeholder: "{secret:PASSWORD}"},
	}
	paths := runPaths{
		containerName: "maestro-0123456789abcdef",
		logDirectory:  filepath.Join(root, "run-0123456789abcdef", "logs"),
		squashPath:    filepath.Join(root, "run-0123456789abcdef", "image.sqsh"),
	}
	commandArgs, err := module.attemptCommandArgs(request, paths, 1, attemptTimeoutPolicy{
		ImageImportTimeout:   module.imageImportTimeout,
		ImportRetryAllowance: module.importRetryAllowance,
	})
	if err != nil {
		t.Fatalf("attemptCommandArgs() error = %v", err)
	}
	commandArgs.Environment["MAESTRO_CONTAINER_REGISTRY_USER"] = "test-user"
	commandArgs.Environment["MAESTRO_CONTAINER_REGISTRY_PASSWORD"] = "test-password"
	return attemptScriptFixture{
		args:             commandArgs.Environment,
		script:           commandArgs.Command,
		binDirectory:     binDirectory,
		capturePath:      filepath.Join(root, "enroot-calls"),
		credentialsPath:  filepath.Join(filepath.Dir(paths.squashPath), ".maestro-enroot", ".credentials"),
		markerPath:       markerPath,
		stdinCapturePath: filepath.Join(root, "enroot-stdin"),
	}
}

func (f attemptScriptFixture) run(t *testing.T, overrides map[string]string) string {
	t.Helper()
	return f.runWithStdin(t, overrides, "")
}

func (f attemptScriptFixture) runWithStdin(t *testing.T, overrides map[string]string, stdin string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "bash", "-c", f.script)
	command.Stdin = strings.NewReader(stdin)
	command.Env = append(os.Environ(),
		"PATH="+f.binDirectory+":"+os.Getenv("PATH"),
		"FAKE_ENROOT_CAPTURE="+f.capturePath,
		"FAKE_CREDENTIALS_PATH="+f.credentialsPath,
		"FAKE_ENROOT_STDIN_CAPTURE="+f.stdinCapturePath,
	)
	for name, value := range f.args {
		command.Env = append(command.Env, name+"="+value)
	}
	for name, value := range overrides {
		command.Env = append(command.Env, name+"="+value)
	}
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("attempt script error = %v\n%s", err, output)
	}
	return string(output)
}

func TestAttemptScriptDoesNotExposeScriptStdinToEnroot(t *testing.T) {
	fixture := newAttemptScriptFixture(t)
	output := fixture.runWithStdin(t, nil, "encoded registry credential\nremaining script bytes\n")
	if _, err := parseAttemptOutput(output); err != nil {
		t.Fatalf("parseAttemptOutput() error = %v\n%s", err, output)
	}
	captured, err := os.ReadFile(fixture.stdinCapturePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(captured) != 0 {
		t.Fatalf("enroot inherited script stdin: %q", captured)
	}
}

func TestAttemptScriptMakesItsBackoffTheOnlyImportRetryOwner(t *testing.T) {
	fixture := newAttemptScriptFixture(t)
	fixture.run(t, map[string]string{"MAESTRO_IMPORT_TIMEOUT_SECONDS": "37"})
	captured, err := os.ReadFile(fixture.capturePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(captured), "IMPORT_ENV\t30\t0\t37\n") {
		t.Fatalf("enroot import environment = %q, want explicit connect, retry, and transfer controls", captured)
	}
}

func TestAttemptScriptPreservesLiteralInputsAndClearsCredentials(t *testing.T) {
	fixture := newAttemptScriptFixture(t)
	output := fixture.run(t, nil)
	status, err := parseAttemptOutput(output)
	if err != nil {
		t.Fatalf("parseAttemptOutput() error = %v\n%s", err, output)
	}
	result := classifyAttempt(status)
	if result.Result != ResultPass || result.Category != "caller" {
		t.Fatalf("classifyAttempt() = %#v", result)
	}
	capture, err := os.ReadFile(fixture.capturePath)
	if err != nil {
		t.Fatal(err)
	}
	captured := string(capture)
	if !strings.Contains(captured, "CALL\tstart\t--rw\t-m\t/host/data:/container/data:none:bind,x-create=auto,ro,private\t") {
		t.Fatalf("missing read-only mount in enroot start arguments: %q", captured)
	}
	if strings.Contains(captured, "SUDO\t") {
		t.Fatalf("default lifecycle unexpectedly used sudo: %q", captured)
	}
	if !strings.Contains(captured, "credentials-cleared") || !strings.Contains(captured, "literal argument") || !strings.Contains(captured, "$(touch "+fixture.markerPath+")") {
		t.Fatalf("enroot calls = %q", captured)
	}
	if _, err := os.Stat(fixture.credentialsPath); !os.IsNotExist(err) {
		t.Fatalf("registry credentials remain after import: %v", err)
	}
	if _, err := os.Stat(fixture.markerPath); !os.IsNotExist(err) {
		t.Fatalf("literal command substitution was executed: %v", err)
	}
}

func TestReadOnlyMountBlocksLateSubmounts(t *testing.T) {
	if _, err := exec.LookPath("enroot-mount"); err != nil {
		t.Skip("requires enroot-mount")
	}
	if err := exec.Command("unshare", "--mount", "--propagation", "private", "true").Run(); err != nil {
		t.Skipf("requires an isolated mount namespace: %v", err)
	}

	root := t.TempDir()
	request := validRunRequest()
	request.Mounts = []Mount{{
		Source:   filepath.Join(root, "source"),
		Target:   filepath.Join(root, "target"),
		ReadOnly: true,
	}}
	args, err := (&Module{}).attemptCommandArgs(request, runPaths{}, 1, attemptTimeoutPolicy{
		ImageImportTimeout:   time.Minute,
		ImportRetryAllowance: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// A shared control bind must receive the late mount for this test to be meaningful.
	cmd := exec.Command("unshare", "--mount", "--propagation", "private", "bash", "-c", `
set -euo pipefail
mkdir -p source/late control volume
touch source/input volume/marker
mount --bind source source
mount --make-shared source
mount --bind source control
tr ':' ' ' <<< "$1" | enroot-mount -
test -f target/input
mount --bind volume source/late
test -f control/late/marker
test ! -e target/late/marker
`, "propagation", args.Environment["MAESTRO_CONTAINER_MOUNT_0"])
	cmd.Dir = root
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("read-only mount propagation: %v\n%s", err, output)
	}
}

func TestAttemptScriptMountByteLimit(t *testing.T) {
	// Include a multibyte character so a character count would miss the overflow.
	const prefix = "/input:/data-µ"
	mount := prefix + strings.Repeat("x", 4094-len(prefix))
	for _, test := range []struct {
		name      string
		overrides map[string]string
		wantFail  bool
	}{
		{"at limit", map[string]string{"MAESTRO_CONTAINER_MOUNT_0": mount}, false},
		{"second mount over limit", map[string]string{
			"MAESTRO_CONTAINER_MOUNT_COUNT": "2",
			"MAESTRO_CONTAINER_MOUNT_1":     mount + "x",
		}, true},
		{"logs mount over limit", map[string]string{
			"MAESTRO_CONTAINER_LOG_DIRECTORY": "/" + strings.Repeat("x", 4094-len("/container:/logs")),
		}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newAttemptScriptFixture(t)
			output := fixture.run(t, test.overrides)
			status, err := parseAttemptOutput(output)
			if err != nil {
				t.Fatal(err)
			}
			result := classifyAttempt(status)
			if !test.wantFail {
				if result.Result != ResultPass {
					t.Fatalf("valid mount rejected: %#v", result)
				}
				return
			}
			if result.Result != ResultFail || result.Retryable || !strings.Contains(result.Message, "4094 bytes") {
				t.Fatalf("expected a terminal mount length error, got %#v", result)
			}
			if _, err := os.Stat(fixture.capturePath); !os.IsNotExist(err) {
				t.Fatalf("expected no Enroot calls, capture stat error = %v", err)
			}
		})
	}
}

func TestAttemptScriptRunsPrivilegedLifecycleThroughSudo(t *testing.T) {
	fixture := newAttemptScriptFixture(t)
	output := fixture.run(t, map[string]string{
		"FAKE_REQUIRE_SUPERUSER":        "1",
		"MAESTRO_CONTAINER_RUN_AS_ROOT": "true",
	})
	status, err := parseAttemptOutput(output)
	if err != nil {
		t.Fatalf("parseAttemptOutput() error = %v\n%s", err, output)
	}
	if result := classifyAttempt(status); result.Result != ResultPass {
		t.Fatalf("classifyAttempt() = %#v", result)
	}
	capture, err := os.ReadFile(fixture.capturePath)
	if err != nil {
		t.Fatal(err)
	}
	captured := string(capture)
	for _, command := range []string{"remove", "create", "start"} {
		if !strings.Contains(captured, "SUDO\t--non-interactive\t--preserve-env=ENROOT_ALLOW_SUPERUSER\tenroot\t"+command) {
			t.Fatalf("privileged %s call missing from %q", command, captured)
		}
	}
	if strings.Count(captured, "CALL\tremove") != 2 {
		t.Fatalf("privileged cleanup did not reach Enroot twice: %q", captured)
	}
	if strings.Contains(captured, "SENSITIVE_ENV") {
		t.Fatalf("privileged cleanup received registry environment: %q", captured)
	}
	if strings.Contains(captured, "SUDO\t--non-interactive\t--preserve-env=ENROOT_ALLOW_SUPERUSER\tenroot\timport") {
		t.Fatalf("image import unexpectedly used sudo: %q", captured)
	}
}

func TestAttemptScriptReadsRootOwnedResultSafely(t *testing.T) {
	fixture := newAttemptScriptFixture(t)
	output := fixture.run(t, map[string]string{
		"FAKE_ROOT_OUTPUT_LOCKED":       "1",
		"MAESTRO_CONTAINER_RUN_AS_ROOT": "true",
	})
	status, err := parseAttemptOutput(output)
	if err != nil {
		t.Fatalf("parseAttemptOutput() error = %v\n%s", err, output)
	}
	if result := classifyAttempt(status); result.Result != ResultPass || result.Category != "caller" {
		t.Fatalf("classifyAttempt() = %#v", result)
	}
	capture, err := os.ReadFile(fixture.capturePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(capture), "SUDO\t--non-interactive\tdd\tiflag=nofollow,count_bytes") {
		t.Fatalf("root result was not read through the bounded privileged reader: %q", capture)
	}
}

func TestAttemptScriptDoesNotFollowResultSymlink(t *testing.T) {
	fixture := newAttemptScriptFixture(t)
	target := filepath.Join(t.TempDir(), "host-result.json")
	if err := os.WriteFile(target, []byte(`{"result":"PASS","message":"host secret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	output := fixture.run(t, map[string]string{"FAKE_RESULT_SYMLINK_TARGET": target})
	if strings.Contains(output, "host secret") {
		t.Fatalf("attempt script followed a container-owned result symlink: %q", output)
	}
	status, err := parseAttemptOutput(output)
	if err != nil {
		t.Fatalf("parseAttemptOutput() error = %v", err)
	}
	result := classifyAttempt(status)
	if result.Result != ResultFail || result.Category != CategoryResult {
		t.Fatalf("classifyAttempt() = %#v, want fail-closed result error", result)
	}
}

func TestCleanupScriptRemovesKnownAttemptContainersAndOwnedRunDirectory(t *testing.T) {
	root := t.TempDir()
	binDirectory := filepath.Join(root, "bin")
	if err := os.Mkdir(binDirectory, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTestExecutable(t, binDirectory, "timeout", passthroughTimeoutScript)
	writeTestExecutable(t, binDirectory, "sudo", recordingSudoScript)
	writeTestExecutable(t, binDirectory, "enroot", `#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >>"$FAKE_ENROOT_CAPTURE"
`)
	writeMountTableFixture(t, binDirectory, ordinaryMountTable, 0)
	writeTestExecutable(t, binDirectory, "rm", `#!/bin/bash
set -euo pipefail
arguments=()
for argument in "$@"; do
	case "$argument" in
	--one-file-system|--) ;;
	*) arguments+=("$argument") ;;
	esac
done
exec /bin/rm "${arguments[@]}"
`)

	runDirectory := filepath.Join(root, "run-0123456789abcdef")
	if err := os.MkdirAll(filepath.Join(runDirectory, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDirectory, "image.sqsh"), []byte("squash"), 0o600); err != nil {
		t.Fatal(err)
	}
	lockedDirectory := filepath.Join(runDirectory, "logs", "attempt-1", "container", "locked")
	if err := os.MkdirAll(lockedDirectory, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockedDirectory, "root.log"), []byte("root output"), 0o000); err != nil {
		t.Fatal(err)
	}
	externalTarget := filepath.Join(root, "external.log")
	if err := os.WriteFile(externalTarget, []byte("external"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(externalTarget, filepath.Join(lockedDirectory, "external-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(lockedDirectory, 0o000); err != nil {
		t.Fatal(err)
	}
	paths := runPaths{
		identifier:    "0123456789abcdef",
		containerName: "maestro-0123456789abcdef",
		logDirectory:  filepath.Join(runDirectory, "logs"),
		squashPath:    filepath.Join(runDirectory, "image.sqsh"),
	}
	args := cleanupCommandArgs("node-1", paths, 2, true)
	if args.Environment["MAESTRO_CONTAINER_RUN_AS_ROOT"] != "true" {
		t.Fatalf("cleanup run-as-root control = %q", args.Environment["MAESTRO_CONTAINER_RUN_AS_ROOT"])
	}
	command := exec.Command("bash", "-c", args.Command)
	capturePath := filepath.Join(root, "enroot-calls")
	command.Env = append(os.Environ(), "PATH="+binDirectory+":"+os.Getenv("PATH"), "FAKE_ENROOT_CAPTURE="+capturePath)
	for name, value := range args.Environment {
		command.Env = append(command.Env, name+"="+value)
	}
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("cleanup script error = %v\n%s", err, output)
	}
	captured, err := os.ReadFile(capturePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{
		"SUDO\t--non-interactive\t--preserve-env=ENROOT_ALLOW_SUPERUSER\tenroot\tremove\t-f\tmaestro-0123456789abcdef-attempt-1",
		"remove -f maestro-0123456789abcdef-attempt-1",
		"SUDO\t--non-interactive\t--preserve-env=ENROOT_ALLOW_SUPERUSER\tenroot\tremove\t-f\tmaestro-0123456789abcdef-attempt-2",
		"remove -f maestro-0123456789abcdef-attempt-2",
		"SUDO\t--non-interactive\tbash\t-c",
	} {
		if !strings.Contains(string(captured), fragment) {
			t.Fatalf("cleanup calls = %q, want fragment %q", captured, fragment)
		}
	}
	if _, statErr := os.Stat(runDirectory); !os.IsNotExist(statErr) {
		t.Fatalf("run directory remains after cleanup: %v", statErr)
	}
	targetInfo, err := os.Stat(externalTarget)
	if err != nil {
		t.Fatal(err)
	}
	if targetInfo.Mode().Perm() != 0o600 {
		t.Fatalf("cleanup changed symlink target mode to %o", targetInfo.Mode().Perm())
	}
}
