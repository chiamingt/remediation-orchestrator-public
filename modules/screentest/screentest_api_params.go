// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

// Request validation and response helpers shared by the /api/v1/screen-test read endpoints.

const (
	apiScreenTestDefaultPageSize = 100
	maxPhaseNumber               = 100
)

// writeJSON marshals before writing, so an encoding failure yields a 500 rather
// than a truncated body under a 200 that has already been sent.
func (m *Module) writeJSON(w http.ResponseWriter, r *http.Request, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		m.logger.Error("failed to encode API response", "error", err, "path", r.URL.Path)
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
	body = append(body, '\n')

	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(body); err != nil {
		m.logger.Error("failed to write API response", "error", err, "path", r.URL.Path)
	}
}

// pageResponse is the offset-paginated envelope for the screen-test read
// endpoints. TotalCount is the unpaginated match count.
type pageResponse[T any] struct {
	Data       []T  `json:"data"`
	TotalCount int  `json:"total_count"`
	Page       int  `json:"page"`
	PageSize   int  `json:"page_size"`
	HasMore    bool `json:"has_more"`
}

// hasMorePages stops at maxPage so clients are never directed to a page the API rejects.
func hasMorePages(page, pageSize, returned, total, maxPage int) bool {
	return page < maxPage && (page-1)*pageSize+returned < total
}

// checkOrchestrationExists returns a 404 *httpresponse.Error when workflowID names no
// orchestration this tenant can see. Without it an unknown ID reads exactly
// like one that has produced nothing yet.
func (m *Module) checkOrchestrationExists(ctx context.Context, workflowID string) error {
	_, err := GetLatestScreenTestRunIDByWorkflowID(ctx, m.pool, workflowID)
	switch {
	case errors.Is(err, ErrNotFound):
		return &httpresponse.Error{Status: http.StatusNotFound, Message: "no such orchestration workflow"}
	case err != nil:
		m.logger.Error("failed to look up screen test orchestration", "error", err, "workflow_id", workflowID)
		return internalError("failed to look up screen test orchestration")
	}
	return nil
}

func badRequest(err error) error {
	return &httpresponse.Error{Status: http.StatusBadRequest, Message: err.Error()}
}

func internalError(message string) error {
	return &httpresponse.Error{Status: http.StatusInternalServerError, Message: message}
}

// validateQueryParams rejects a parameter the endpoint does not read, or one
// supplied blank. Either way the filter drops out and the caller gets a 200.
func validateQueryParams(query url.Values, allowed ...string) error {
	if rejected := rejectedQueryParams(query, allowed...); rejected != nil {
		return rejected
	}
	return nil
}

// reportQueryError returns nil when the query is valid. Otherwise the client
// gets a fixed message, and the full validator text stays in the log.
func reportQueryError(query url.Values, allowed ...string) *httpresponse.Error {
	rejected := rejectedQueryParams(query, allowed...)
	if rejected == nil {
		return nil
	}
	return &httpresponse.Error{Status: http.StatusBadRequest, Message: rejected.publicMessage(), Cause: rejected, LogMessage: "invalid report query parameters", LogLevel: slog.LevelInfo}
}

func rejectedQueryParams(query url.Values, allowed ...string) *queryParamError {
	// Middleware resolves ?tenant= on every route and leaves it in the URL.
	accepted := append(slices.Clone(allowed), router.TenantQueryParam)

	var unknown, empty []string
	for name := range query {
		switch {
		case !slices.Contains(accepted, name):
			unknown = append(unknown, name)
		case name == router.TenantQueryParam:
		case strings.TrimSpace(query.Get(name)) == "":
			empty = append(empty, name)
		}
	}
	if len(unknown) == 0 && len(empty) == 0 {
		return nil
	}

	// Sorted because map iteration order would otherwise vary between requests.
	slices.Sort(accepted)
	slices.Sort(unknown)
	slices.Sort(empty)
	return &queryParamError{unknown: unknown, empty: empty, accepted: accepted}
}

// maxPublicParamLen bounds a caller-supplied key echoed back in a response.
const maxPublicParamLen = 64

type queryParamError struct {
	unknown, empty, accepted []string
}

func (e *queryParamError) Error() string {
	if len(e.unknown) > 0 {
		return fmt.Sprintf("unknown query parameter(s): %s; this endpoint accepts %s",
			strings.Join(e.unknown, ", "), strings.Join(e.accepted, ", "))
	}
	return fmt.Sprintf("empty query parameter(s): %s; omit a parameter rather than sending it blank",
		strings.Join(e.empty, ", "))
}

// publicMessage names only the first rejected key, so the response never
// lists the accepted parameters or echoes an unbounded caller string.
func (e *queryParamError) publicMessage() string {
	prefix, name := "unsupported query parameter ", ""
	if len(e.unknown) > 0 {
		name = e.unknown[0]
	} else {
		prefix, name = "empty query parameter ", e.empty[0]
	}
	if len(name) > maxPublicParamLen {
		// Cut at a rune start so a multibyte character is never split.
		cut := 0
		for i := range name {
			if i > maxPublicParamLen {
				break
			}
			cut = i
		}
		name = name[:cut]
	}
	return prefix + strconv.Quote(name)
}

// parseSortDirParam reads a sort direction, defaulting to descending when absent.
func parseSortDirParam(query url.Values) (string, error) {
	v := strings.TrimSpace(query.Get("sort_dir"))
	if v == "" {
		return "desc", nil
	}
	if v != "asc" && v != "desc" {
		return "", fmt.Errorf("invalid sort_dir: %q must be asc or desc", v)
	}
	return v, nil
}

// parseOptionalTimeParam is parseTimeParam with an absent value allowed, which
// the stores read as an unbounded range end. The format is named in the error
// because a caller that got it wrong needs to know what to send instead.
func parseOptionalTimeParam(query url.Values, name string) (time.Time, error) {
	if strings.TrimSpace(query.Get(name)) == "" {
		return time.Time{}, nil
	}
	parsed, err := parseTimeParam(query, name)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: must be RFC3339", err)
	}
	return parsed, nil
}
