// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The synthetic fixture keeps the workflow-facing entrypoint contract independent
// of the Go constants so renaming the entrypoint requires an explicit compatibility update.
func TestTouchlessPipelineEntrypointMatchesContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("testdata", "workflow_catalog_contract.star"))
	if err != nil {
		t.Fatalf("read workflow catalog contract fixture: %v", err)
	}
	fixture := string(contents)

	entrypointDef := "def " + TouchlessPipelineEntrypointName + "("
	if !strings.Contains(fixture, entrypointDef) {
		t.Fatalf("contract fixture missing registered entrypoint definition %q", entrypointDef)
	}

	registerCall := "register_workflow(" + TouchlessPipelineEntrypointName + ")"
	if !strings.Contains(fixture, registerCall) {
		t.Fatalf("contract fixture missing registered workflow call %q", registerCall)
	}
}
