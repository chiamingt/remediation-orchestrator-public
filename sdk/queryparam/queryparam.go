// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package queryparam reads the query parameters of the JSON API routes. Each
// function returns an error with a message for the client when the value is not
// valid. The functions do not use a default value in place of a value that is
// not valid.
package queryparam

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/sliceutil"
)

// CSV splits the comma-separated parameter name into trimmed items. It returns
// nil when the parameter is absent. It returns an error when the parameter has
// only commas and spaces, such as ",,", because a store reads an empty list as
// no filter.
func CSV(query url.Values, name string) ([]string, error) {
	raw := query.Get(name)
	values := sliceutil.SplitAndTrim(raw)
	if raw != "" && len(values) == 0 {
		return nil, fmt.Errorf("invalid %s: no values", name)
	}
	return values, nil
}

// PositiveInt reads the integer parameter name. It returns defaultValue when the
// parameter is absent. It returns an error when the value is not an integer, is
// less than 1, or is more than maxValue.
func PositiveInt(query url.Values, name string, defaultValue, maxValue int) (int, error) {
	raw := strings.TrimSpace(query.Get(name))
	if raw == "" {
		return defaultValue, nil
	}

	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: must be an integer between 1 and %d", name, maxValue)
	}
	if parsed < 1 {
		return 0, fmt.Errorf("invalid %s: must be at least 1", name)
	}
	if parsed > maxValue {
		return 0, fmt.Errorf("invalid %s: %d exceeds the maximum of %d", name, parsed, maxValue)
	}
	return parsed, nil
}
