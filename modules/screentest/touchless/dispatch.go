// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

const dispatchSenderTouchless = "maestro/touchless"

func dispatchInvocations(invocations []specInvocation) []sharedresultstore.DispatchInvocation {
	out := make([]sharedresultstore.DispatchInvocation, len(invocations))
	for i, invocation := range invocations {
		// a conversion, so a field added to one side fails to compile until the other follows
		out[i] = sharedresultstore.DispatchInvocation(invocation)
	}
	return out
}
