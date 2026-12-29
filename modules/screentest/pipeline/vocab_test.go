// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"testing"
)

// TestPipelineVocabularyStringValues pins the serialized values consumed by
// Starlark workflows. A renamed value would break existing workflow callers.
func TestPipelineVocabularyStringValues(t *testing.T) {
	cases := []struct {
		name     string
		got      string
		expected string
	}{
		// TRANSITION.* (NodeTransitionType)
		{"PHASE_STARTED", string(NodeTransitionPhaseStarted), "PHASE_STARTED"},
		{"PHASE_PASSED", string(NodeTransitionPhasePassed), "PHASE_PASSED"},
		{"PHASE_FAILED", string(NodeTransitionPhaseFailed), "PHASE_FAILED"},
		{"PHASE_ERRORED", string(NodeTransitionPhaseErrored), "PHASE_ERRORED"},
		{"PHASE_SKIPPED", string(NodeTransitionPhaseSkipped), "PHASE_SKIPPED"},
		{"PHASE_CANCELED", string(NodeTransitionPhaseCanceled), "PHASE_CANCELED"},
		{"EXCLUDED", string(NodeTransitionExcluded), "EXCLUDED"},
		{"MOVED_TO_NEXT_PHASE_RESERVATION", string(NodeTransitionMovedToNextPhaseReservation), "MOVED_TO_NEXT_PHASE_RESERVATION"},
		{"ROUTED_TO_BREAKFIX", string(NodeTransitionRoutedToBreakfix), "ROUTED_TO_BREAKFIX"},
		{"ROUTED_TO_UNHEALTHY", string(NodeTransitionRoutedToUnhealthy), "ROUTED_TO_UNHEALTHY"},
		{"MOVED_TO_HEALTHY", string(NodeTransitionMovedToHealthy), "MOVED_TO_HEALTHY"},

		// STATUS.* (PhaseStatusType)
		{"STATUS_NONE", string(PhaseStatusNone), "NONE"},
		{"STATUS_DISCOVERED", string(PhaseStatusDiscovered), "DISCOVERED"},
		{"STATUS_IN_PROGRESS", string(PhaseStatusInProgress), "IN_PROGRESS"},
		{"STATUS_PASSED", string(PhaseStatusPassed), "PASSED"},
		{"STATUS_FAILED", string(PhaseStatusFailed), "FAILED"},
		{"STATUS_ERRORED", string(PhaseStatusErrored), "ERRORED"},
		{"STATUS_SKIPPED", string(PhaseStatusSkipped), "SKIPPED"},
		// spec files write these strings; a renamed value orphans every spec
		{"LAUNCH_MODE_ALL_OR_NOTHING", string(LaunchModeAllOrNothing), "all_or_nothing"},
		{"LAUNCH_MODE_AVAILABLE", string(LaunchModeAvailable), "available"},
		{"STATUS_CANCELED", string(PhaseStatusCanceled), "CANCELED"},

		// PHASE.* (PhaseType)
		{"PHASE_NONE", string(PhaseNone), "NONE"},
		{"PHASE_SNST", string(PhaseSNST), "SNST"},
		{"PHASE_MNST", string(PhaseMNST), "MNST"},
		{"PHASE_MRST", string(PhaseMRST), "MRST"},
		{"PHASE_WLST", string(PhaseWLST), "WLST"},
		{"PHASE_FAST_IN_DOMAIN", string(PhaseFastInDomain), "FAST_IN_DOMAIN"},
		{"PHASE_FAST_CROSS_DOMAIN", string(PhaseFastCrossDomain), "FAST_CROSS_DOMAIN"},

		// REASON.* (ReasonCodeType)
		{"REASON_NONE", string(ReasonCodeNone), "NONE"},
		{"REASON_SLURM_UNHEALTHY", string(ReasonCodeSlurmUnhealthy), "SLURM_UNHEALTHY"},
		{"REASON_NODE_LOCKED", string(ReasonCodeNodeLocked), "NODE_LOCKED"},
		{"REASON_NODE_NOT_ELIGIBLE", string(ReasonCodeNodeNotEligible), "NODE_NOT_ELIGIBLE"},
		{"REASON_FAILURE_CAP_EXCEEDED", string(ReasonCodeFailureCapExceeded), "FAILURE_CAP_EXCEEDED"},
	}

	for _, c := range cases {
		if c.got != c.expected {
			t.Errorf("%s: Go enum value %q != expected %q (workflow-facing string contract)", c.name, c.got, c.expected)
		}
	}
}

// TestPhaseTypeValidIsTokenWellFormednessOnly pins that any well-formed name is
// a phase: the check is on the token's form, never on a list of known phases
func TestPhaseTypeValidIsTokenWellFormednessOnly(t *testing.T) {
	tests := []struct {
		name  string
		phase PhaseType
		want  bool
	}{
		{"registered non-enum phase", PhaseFastInDomain, true},
		{"empty string", PhaseType(""), false},
		{"lowercase token", PhaseType("fast_in_domain"), false},
		{"token with space", PhaseType("FAST IN DOMAIN"), false},
		{"well-formed unregistered token", PhaseType("SOME_FUTURE_PHASE"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.phase.Valid(); got != tt.want {
				t.Errorf("PhaseType(%q).Valid() = %v, want %v", tt.phase, got, tt.want)
			}
		})
	}
}
