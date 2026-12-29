// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"golang.org/x/crypto/ssh"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/agentrelay/callhome"
	callhomev1 "github.com/dsx-ai-factory/remediation-orchestrator/sdk/agentrelay/callhome/v1"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/sshexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/vaultssh"
)

// Separate types so a workflow can tell "fix Maestro's config" from "fix
// Vault's side".
const (
	nicoSSHConfigErrorType = "NICoSSHConfigError"
	nicoSSHVaultErrorType  = "NICoSSHVaultError"
	// Retryable: the command is still running and the next attempt reattaches.
	nicoSSHCommandStillRunningErrorType = "NICoSSHCommandStillRunningError"
	// Retryable: the tunnel died, not the command. The next attempt redials.
	nicoSSHTransportErrorType       = "NICoSSHTransportError"
	nicoSSHCommandFailedErrorType   = "NICoSSHCommandFailedError"
	nicoSSHUserTimeoutErrorType     = "NICoSSHUserTimeoutError"
	nicoSSHSecretNotFoundErrorType  = "NICoSSHSecretNotFoundError"
	nicoSSHCleanupFailedErrorType   = "NICoSSHCleanupFailedError"
	nicoSSHNodeUnreachableErrorType = "NICoSSHNodeUnreachableError"
)

// sshContactBudget bounds how long dials may fail before the activity gives up
// for good. Transport failures must retry — an Agent reconnect is routine —
// but screening exists to find broken nodes, so one that stays unreachable
// this long is a finding, not something to poll for 72 hours. A var only so
// tests can shorten it.
var sshContactBudget = 30 * time.Minute

// A failed dial never reaches sshexec.RunCleanup, which records every other
// label on this counter.
const sshCleanupOutcomeConnectionFailure = "connection_failure"

// Outcomes for the maestro_nico_ssh_dials_total counter. "exhausted" means
// the Agent's tunnel cap is smaller than the current fan-out.
const (
	sshDialOutcomeOpened      = "opened"
	sshDialOutcomeDenied      = "denied"
	sshDialOutcomeUnavailable = "unavailable"
	sshDialOutcomeExhausted   = "exhausted"
	sshDialOutcomeConfig      = "config"
)

// heartbeatCloseMargin is how long before the server's heartbeat deadline an
// attempt stops itself, so its own error reaches the server first.
const heartbeatCloseMargin = 30 * time.Second

// cancelCleanupCloseMargin is the same idea for the cleanup activity, bounded
// by its start-to-close timeout instead (it has no heartbeat).
const cancelCleanupCloseMargin = 5 * time.Second

// sshCertAuthoritySource reads a Vault SSH mount's CA public key and signs a
// throwaway in-memory key for one connection's certificate.
// vaultssh.SignerSource implements it; a test can stand in for Vault.
type sshCertAuthoritySource interface {
	CAPublicKey(ctx context.Context, mount string) (string, error)
	IssueCertificateSigner(ctx context.Context, principal string) (ssh.Signer, error)
}

// FetchSSHUserCAPublicKeyActivity reads the user CA public key from the Vault
// SSH mount that signs Maestro's SSH certificates. One step of the screening
// operating system reconciler: the key becomes the TrustedUserCAKeys material
// create_screening_operating_system embeds. User scripts never call it.
func (a *activities) FetchSSHUserCAPublicKeyActivity(ctx context.Context, _ FetchSSHUserCAPublicKeyArgs) (*FetchSSHUserCAPublicKeyResult, error) {
	if a.sshSigner == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"nico ssh is not configured; add a [modules.nico.ssh] section", nicoSSHConfigErrorType, nil)
	}
	key, err := a.sshSigner.CAPublicKey(ctx, a.sshUserCAMount)
	if err != nil {
		// The error carries the Vault URL and response body into workflow
		// history. Deliberate: history is operator-only, the same audience as
		// the config holding the address, and the body is Vault's errors JSON,
		// never credential material.
		return nil, classifySSHError(err, activity.GetInfo(ctx).Attempt)
	}
	return &FetchSSHUserCAPublicKeyResult{PublicKey: key}, nil
}

// classifySSHError fails fast on failures no retry can fix, mirroring
// classifyNICoActivityError: retry-worthy statuses are allowlisted and every
// other Vault response is permanent.
func classifySSHError(err error, attempt int32) error {
	var vaultErr *vaultssh.ResponseError
	if !errors.As(err, &vaultErr) {
		// Non-HTTP failures stay retryable: vaultssh does not type its
		// permanent ones yet, and over-retrying is the safer default.
		return err
	}
	switch {
	case vaultErr.StatusCode == http.StatusUnauthorized,
		vaultErr.StatusCode == http.StatusForbidden:
		// Vault answers 403 both for an expired token and for a policy that
		// denies the path, and the two are indistinguishable. vaultssh drops
		// its cached token on these, so the retry logs in again: if a second
		// attempt is still denied the token was never the problem.
		if attempt > 1 {
			return temporal.NewNonRetryableApplicationError(err.Error(), nicoSSHVaultErrorType, err)
		}
		return err
	// 412 is Vault's performance-standby stale-read signal.
	case vaultErr.StatusCode == http.StatusPreconditionFailed,
		vaultErr.StatusCode == http.StatusRequestTimeout,
		vaultErr.StatusCode == http.StatusTooEarly,
		vaultErr.StatusCode == http.StatusTooManyRequests,
		vaultErr.StatusCode >= http.StatusInternalServerError:
		return err
	}
	return temporal.NewNonRetryableApplicationError(err.Error(), nicoSSHVaultErrorType, err)
}

// nodeUnreachableDialError reports whether a dial failure implicates the node
// itself: the Agent could not reach it, or it accepted the TCP stream but
// never spoke SSH.
func nodeUnreachableDialError(err error) bool {
	if errors.Is(err, errSSHHandshakeTimeout) {
		return true
	}
	var relayErr *callhome.RelayError
	return errors.As(err, &relayErr) && relayErr.Code == callhomev1.ErrorCode_ERROR_CODE_UPSTREAM_UNAVAILABLE
}

// sshAddress defaults the SSH port so scripts can pass a bare hostname.
func sshAddress(host string) string {
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(host, "22")
}

// SSHBashActivity runs a bash script on a screening node through the data
// hall's Agent tunnel. The command runs detached in a directory keyed by the
// execution handle, so a retry reattaches instead of launching twice. A
// still-running command is a retryable error: the retry loop is what keeps a
// long command alive.
func (a *activities) SSHBashActivity(ctx context.Context, args SSHBashArgs) (*SSHBashResult, error) {
	if a.sshSigner == nil || a.sshConfig == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"nico ssh is not configured; add a [modules.nico.ssh] section", nicoSSHConfigErrorType, nil)
	}
	// Resolve secret references first so a reference is never exported
	// literally onto the node. A missing secret is permanent.
	env, err := secrets.ResolveEnvironment(ctx, args.Env, secrets.Get)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"secret not authorized or loaded", nicoSSHSecretNotFoundErrorType, err)
	}

	logger := activity.GetLogger(ctx)
	activityInfo := activity.GetInfo(ctx)
	if args.Timeout > activityInfo.ScheduleToCloseTimeout {
		logger.Warn("User timeout is longer than the schedule-to-close timeout; the activity timeout applies instead",
			"user_timeout", args.Timeout, "schedule_to_close_timeout", activityInfo.ScheduleToCloseTimeout)
		args.Timeout = activityInfo.ScheduleToCloseTimeout
	}
	managementDirectory, err := sshexec.ManagementDirectory(
		a.sshConfig.executionManagementDirectory(),
		activityInfo.WorkflowExecution.RunID,
		activityInfo.ActivityID,
		args.ExecutionHandle,
	)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"invalid SSH execution handle", nicoSSHConfigErrorType, err)
	}

	// Without a heartbeat the deadline below lands in the past and every
	// attempt fails before reaching the node, retrying for the full 72 hours.
	if activityInfo.HeartbeatTimeout <= heartbeatCloseMargin {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("ssh_bash requires a heartbeat timeout longer than %s, got %s", heartbeatCloseMargin, activityInfo.HeartbeatTimeout),
			nicoSSHConfigErrorType, nil)
	}
	// Dial with execCtx, not ctx: the tunnel must die on the same deadline as
	// the SSH session using it, or closing the session can hang on a dead
	// tunnel.
	execDeadline := activityInfo.StartedTime.Add(activityInfo.HeartbeatTimeout - heartbeatCloseMargin)
	execCtx, cancelExec := context.WithDeadline(ctx, execDeadline)
	defer cancelExec()

	// Heartbeat details carry the last time a dial succeeded, so retries can
	// tell a long command on a healthy node from a node that stopped answering.
	// Attempt start is the baseline for a node never reached at all.
	lastContact := activityInfo.ScheduledTime
	if activity.HasHeartbeatDetails(ctx) {
		var recorded time.Time
		if detailsErr := activity.GetHeartbeatDetails(ctx, &recorded); detailsErr == nil && !recorded.IsZero() {
			lastContact = recorded
		}
	}

	address := sshAddress(args.Host)
	// Ping before dialing so a slow dial does not trip the heartbeat timeout.
	// Re-record the contact time: a bare ping would erase it for the next
	// attempt.
	activity.RecordHeartbeat(ctx, lastContact)
	client, conn, closeClient, err := a.sshClientThroughTunnel(execCtx, args.DataHall, address, "")
	a.recordSSHDialOutcome(ctx, "ssh_bash", sshDialOutcome(err))
	if err != nil {
		// Cancellation must win so the workflow-side cleanup still runs.
		if errors.Is(err, context.Canceled) || errors.Is(execCtx.Err(), context.Canceled) {
			return nil, context.Canceled
		}
		// Past the user timeout, an unreachable node must not keep retrying:
		// without a connection no kill is possible, so fail permanently now,
		// as ssh.bash does. Skipped on attempt 1 like the post-dial check.
		if activityInfo.Attempt > 1 && args.Timeout > 0 && time.Since(activityInfo.ScheduledTime) > args.Timeout {
			return nil, sshUserTimeoutError(args, activityInfo)
		}
		// The budget only judges failures the node can be blamed for. Agent
		// slot exhaustion or an Agent mid-reconnect can also last this long,
		// and marking the node unreachable for those would be a false finding.
		if nodeUnreachableDialError(err) && time.Since(lastContact) > sshContactBudget {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("no successful dial to host %s for %s (budget %s)", args.Host, time.Since(lastContact).Truncate(time.Second), sshContactBudget),
				nicoSSHNodeUnreachableErrorType, err)
		}
		// A failed dial returns no conn; transport provenance arrives as the
		// errSSHTransport stamp in the error chain instead.
		return nil, a.classifySSHBashError(err, execCtx, nil, activityInfo.Attempt)
	}
	defer closeClient()
	activity.RecordHeartbeat(ctx, time.Now())

	executor := &sshexec.Executor{Client: client, Logger: logger, RetryWait: a.sshConfig.commandRetryWait()}

	// User timeout expired on a retry: kill the remote process tree, then fail
	// permanently. A failed kill or probe goes through the classifier so a
	// dropped tunnel retries and the next attempt kills again. Skipped on
	// attempt 1 so the command always gets a chance to run.
	if activityInfo.Attempt > 1 && args.Timeout > 0 && time.Since(activityInfo.ScheduledTime) > args.Timeout {
		// A command can finish between the last poll and this attempt — up to
		// a whole retry backoff. Probe for its exit file first and collect the
		// completed result below instead of reporting a timeout with the
		// output dropped.
		probe, probeErr := executor.ExecuteDirectly(execCtx, fmt.Sprintf("test -s %s", shellquote.Quote(sshexec.Paths(managementDirectory).ExitCodePath)))
		if probeErr != nil {
			return nil, a.classifySSHBashError(fmt.Errorf("probe for command completion after user timeout: %w", probeErr), execCtx, conn, activityInfo.Attempt)
		}
		if probe.ExitCode != 0 {
			if _, killErr := executor.ExecuteDirectly(execCtx, sshexec.KillCommand(managementDirectory, args.KeepDescendantsAlive)); killErr != nil {
				return nil, a.classifySSHBashError(fmt.Errorf("kill remote command after user timeout: %w", killErr), execCtx, conn, activityInfo.Attempt)
			}
			return nil, sshUserTimeoutError(args, activityInfo)
		}
	}

	result, err := executor.ExecuteIdempotently(execCtx, sshexec.Config{
		ManagementDirectory: managementDirectory,
		Command:             args.Script,
		Env:                 env,
		InitialWaitSeconds:  5,
	})
	if err != nil {
		return nil, a.classifySSHBashError(err, execCtx, conn, activityInfo.Attempt)
	}
	return newSSHBashResult(result.ExitCode, result.Stdout, result.Stderr, managementDirectory), nil
}

func sshUserTimeoutError(args SSHBashArgs, activityInfo activity.Info) error {
	elapsed := time.Since(activityInfo.ScheduledTime).Truncate(time.Second)
	return temporal.NewNonRetryableApplicationError(
		fmt.Sprintf("user timeout of %s expired (elapsed %s) for command on host %s", args.Timeout, elapsed, args.Host),
		nicoSSHUserTimeoutErrorType,
		fmt.Errorf("command on host %s exceeded user timeout of %s (elapsed %s)", args.Host, args.Timeout, elapsed),
	)
}

// classifySSHBashError maps a dial or execution failure to a Temporal error.
// The order matters. Cancellation comes first: a workflow cancel also tears
// the tunnel down, and reading that as a transport death would skip the
// workflow-side cleanup. The transport latch comes before the default: an
// Agent reconnect is routine, and "unknown error" would permanently fail a
// command that is still running.
func (a *activities) classifySSHBashError(err error, execCtx context.Context, conn *tunnelConn, attempt int32) error {
	var relayErr *callhome.RelayError
	var vaultErr *vaultssh.ResponseError
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(execCtx.Err(), context.Canceled):
		return context.Canceled
	case errors.Is(err, errSSHHandshakeTimeout):
		// No command was launched. Checked before the deadline row so it is
		// not misreported as a running command. Retryable: a node mid-reimage
		// looks exactly like this.
		return temporal.NewApplicationError(err.Error(), nicoSSHTransportErrorType, err)
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(execCtx.Err(), context.DeadlineExceeded):
		// The per-attempt deadline fired; retry and reattach.
		return temporal.NewApplicationError(
			"SSH command execution exceeded the attempt deadline", nicoSSHCommandStillRunningErrorType, err)
	case errors.Is(err, sshexec.ErrCommandStillRunning):
		return temporal.NewApplicationError("command is still running", nicoSSHCommandStillRunningErrorType, err)
	case errors.Is(err, errSSHTransport):
		// The dial path stamps latched transport failures into the error chain.
		return temporal.NewApplicationError(err.Error(), nicoSSHTransportErrorType, err)
	case errors.Is(err, callhome.ErrTunnelStreamClosed):
		// The gRPC stream carrying the tunnel ended without the Agent's
		// explicit CloseWrite message: the Agent dropped or the network broke.
		return temporal.NewApplicationError(err.Error(), nicoSSHTransportErrorType, err)
	case errors.As(err, &relayErr):
		if relayErr.Retryable {
			return err
		}
		return temporal.NewNonRetryableApplicationError(err.Error(), nicoSSHConfigErrorType, err)
	case errors.Is(err, callhome.ErrCapabilityUnavailable),
		errors.Is(err, errSSHRoute),
		errors.Is(err, errSSHConfig),
		errors.Is(err, sshexec.ErrInvalidConfiguration),
		errors.Is(err, sshexec.ErrUserNotInGroup),
		errors.Is(err, sshexec.ErrManagementDirectoryAlreadyExists),
		errors.Is(err, sshexec.ErrManagementDirectoryCreationFailed),
		errors.Is(err, sshexec.ErrParentDirectoryNotWritable):
		// Maestro-side or node-side setup faults no retry can fix.
		return temporal.NewNonRetryableApplicationError(err.Error(), nicoSSHConfigErrorType, err)
	case errors.Is(err, callhome.ErrSessionNotFound), errors.Is(err, callhome.ErrLocalSessionUnavailable):
		// A missing session on a call-home hall is an Agent reconnect in
		// progress; the dial path already rejected direct halls.
		return temporal.NewApplicationError(err.Error(), nicoSSHTransportErrorType, err)
	case errors.Is(err, sshexec.ErrCommandProcessAborted):
		return temporal.NewNonRetryableApplicationError("command process aborted", nicoSSHCommandFailedErrorType, err)
	case errors.As(err, &vaultErr):
		return classifySSHError(err, attempt)
	}
	if conn != nil {
		if transportErr := conn.TransportError(); transportErr != nil {
			var latchedRelayErr *callhome.RelayError
			if errors.As(transportErr, &latchedRelayErr) && !latchedRelayErr.Retryable {
				return temporal.NewNonRetryableApplicationError(transportErr.Error(), nicoSSHConfigErrorType, errors.Join(err, transportErr))
			}
			return temporal.NewApplicationError(
				"SSH transport failed mid-attempt; the detached command keeps running",
				nicoSSHTransportErrorType, errors.Join(err, transportErr))
		}
	}
	// This also discards an output-read failure after the command completed,
	// matching ssh.bash.
	return temporal.NewNonRetryableApplicationError("unknown error", nicoSSHCommandFailedErrorType, err)
}

func sshDialOutcome(err error) string {
	if err == nil {
		return sshDialOutcomeOpened
	}
	var relayErr *callhome.RelayError
	switch {
	case errors.As(err, &relayErr):
		switch relayErr.Code {
		case callhomev1.ErrorCode_ERROR_CODE_RESOURCE_EXHAUSTED:
			return sshDialOutcomeExhausted
		case callhomev1.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
			callhomev1.ErrorCode_ERROR_CODE_INVALID_REQUEST:
			return sshDialOutcomeDenied
		}
		return sshDialOutcomeUnavailable
	case errors.Is(err, errSSHRoute), errors.Is(err, errSSHConfig), errors.Is(err, callhome.ErrCapabilityUnavailable):
		return sshDialOutcomeConfig
	}
	return sshDialOutcomeUnavailable
}

// recordSSHDialOutcome counts dial outcomes by activity, adding the
// exhausted/denied/config split the dial-duration histogram lacks.
func (a *activities) recordSSHDialOutcome(ctx context.Context, activityName, outcome string) {
	if a.metrics.sshDials == nil {
		return
	}
	a.metrics.sshDials.Add(ctx, 1, metric.WithAttributes(
		attribute.String("activity", activityName),
		attribute.String("outcome", outcome),
	))
}

func (a *activities) recordSSHCleanup(ctx context.Context, outcome string) {
	if a.metrics.sshCancellationCleanups == nil {
		return
	}
	a.metrics.sshCancellationCleanups.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// CancelSSHBashActivity kills the detached remote process group left by an
// ssh_bash attempt. It runs after workflow cancellation, so it opens its own
// tunnel and derives its own deadline: the main activity's context is already
// canceled.
func (a *activities) CancelSSHBashActivity(ctx context.Context, args CancelSSHBashArgs) (*CancelSSHBashResult, error) {
	if a.sshSigner == nil || a.sshConfig == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"nico ssh is not configured; add a [modules.nico.ssh] section", nicoSSHConfigErrorType, nil)
	}
	if args.ExecutionHandle == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"invalid SSH cancellation cleanup request", nicoSSHCleanupFailedErrorType,
			errors.New("execution handle is required"))
	}
	activityInfo := activity.GetInfo(ctx)
	managementDirectory, err := sshexec.ManagementDirectory(
		a.sshConfig.executionManagementDirectory(),
		activityInfo.WorkflowExecution.RunID,
		activityInfo.ActivityID,
		args.ExecutionHandle,
	)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"invalid SSH cancellation cleanup request", nicoSSHCleanupFailedErrorType, err)
	}

	// A deadline in the past could never connect; fail loudly instead of
	// looping.
	if activityInfo.StartToCloseTimeout <= cancelCleanupCloseMargin {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("cancel_ssh_bash requires a start-to-close timeout longer than %s, got %s", cancelCleanupCloseMargin, activityInfo.StartToCloseTimeout),
			nicoSSHConfigErrorType, nil)
	}
	tunnelDeadline := activityInfo.StartedTime.Add(activityInfo.StartToCloseTimeout - cancelCleanupCloseMargin)
	tunnelCtx, cancelTunnel := context.WithDeadline(ctx, tunnelDeadline)
	defer cancelTunnel()

	client, _, closeClient, err := a.sshClientThroughTunnel(tunnelCtx, args.DataHall, sshAddress(args.Host), "")
	a.recordSSHDialOutcome(ctx, "cancel_ssh_bash", sshDialOutcome(err))
	if err != nil {
		a.recordSSHCleanup(ctx, sshCleanupOutcomeConnectionFailure)
		return nil, fmt.Errorf("connect for SSH cancellation cleanup: %w", err)
	}
	defer closeClient()

	executor := &sshexec.Executor{Client: client, Logger: activity.GetLogger(ctx), RetryWait: a.sshConfig.commandRetryWait()}
	outcome, err := sshexec.RunCleanup(tunnelCtx, executor, sshexec.CleanupOptions{
		ManagementDirectory:   managementDirectory,
		KeepDescendantsAlive:  args.KeepDescendantsAlive,
		NonRetryableErrorType: nicoSSHCleanupFailedErrorType,
	}, func(label string) { a.recordSSHCleanup(ctx, label) })
	if err != nil {
		return nil, err
	}
	return &CancelSSHBashResult{Outcome: outcome}, nil
}
