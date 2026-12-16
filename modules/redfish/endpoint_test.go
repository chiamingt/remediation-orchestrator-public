// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redfish

import "testing"

func TestDirectEndpoint(t *testing.T) {
	for _, tc := range []struct{ target, want string }{
		{"bmc.example", "https://bmc.example:443"},
		{"bmc.example.", "https://bmc.example.:443"},
		{buildBMCTarget("", "example.org"), ""},
		{buildBMCTarget("bmc.", "example.org"), ""},
		{"bmc..example.org:8443", ""},
		{"192.0.2.1", "https://192.0.2.1:443"},
		{"bmc.example:8443", "https://bmc.example:8443"},
		{"::1", "https://[::1]:443"},
		{"[::1]", "https://[::1]:443"},
		{"[::1]:8443", "https://[::1]:8443"},
		{"", ""},
		{"https://bmc.example", ""},
		{"bmc/path", ""},
		{"user@bmc", ""},
		{"bmc?x=1", ""},
		{"bmc#x", ""},
		{"bmc:0", ""},
		{"bmc:65536", ""},
		{"bmc:no", ""},
		{":443", ""},
		{"bmc:", ""},
	} {
		t.Run(tc.target, func(t *testing.T) {
			got, err := directEndpoint(tc.target)
			if (err != nil) != (tc.want == "") || got != tc.want {
				t.Fatalf("directEndpoint(%q)=%q,%v; want %q", tc.target, got, err, tc.want)
			}
		})
	}
}
