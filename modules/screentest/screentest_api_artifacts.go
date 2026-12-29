// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/fileutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/queryparam"
)

// runArtifactResponse is one run-level artifact of an orchestration. Location
// is omitted deliberately: it is an internal object-store path, and the
// download-url endpoint is how callers reach the bytes.
type runArtifactResponse struct {
	ArtifactID         int64     `json:"artifact_id"`
	ProducerArtifactID string    `json:"producer_artifact_id"`
	SummaryID          int64     `json:"summary_id"`
	ResultID           *int64    `json:"result_id" extensions:"x-nullable"`
	ChildRunID         string    `json:"child_run_id"`
	TestName           *string   `json:"test_name" extensions:"x-nullable"`
	Name               string    `json:"name"`
	Type               string    `json:"type"`
	Downloadable       bool      `json:"downloadable"`
	CreatedAt          time.Time `json:"created_at"`
}

type runArtifactsResponse = pageResponse[runArtifactResponse]

type artifactDownloadURLResponse struct {
	ArtifactID int64     `json:"artifact_id"`
	Name       string    `json:"name"`
	URL        string    `json:"url"`
	Method     string    `json:"method"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// @Summary List run-level artifacts for a screen test orchestration
// @Description Returns the run-level artifacts declared by the v2 results of one orchestration, oldest run first and in the order the producer declared them within a run. artifact_id is the identifier /api/v1/screen-test/run-artifacts/{artifactID}/download-url takes. It is a row ID that is re-minted when a run's results are re-ingested, so a stale ID answers 404 there; re-list rather than conclude the artifact is gone. producer_artifact_id is the UUID the results payload assigned, and no endpoint accepts it. result_id and test_name identify the test that first referenced the artifact and are null for artifacts no test claimed. name and type are producer-supplied; name is reduced to a bare file name server-side, and when nothing usable remains it is reported as artifact- followed by the artifact_id. downloadable is false while the artifact's location is not yet an object-store URI, and download-url answers 404 for it. 1.0.x results have no artifacts concept and contribute no rows.
// @Tags screen-test
// @Produce json
// @Param workflowID path string true "Orchestration workflow ID"
// @Param page query int false "1-based page number" default(1)
// @Param page_size query int false "Artifacts per page (1-200)" default(100)
// @Success 200 {object} runArtifactsResponse
// @Failure 400 {object} httpresponse.Body "Bad Request"
// @Failure 404 {object} httpresponse.Body "Not Found"
// @Failure 500 {object} httpresponse.Body "Internal Server Error"
// @Failure 503 {object} httpresponse.Body "Service Unavailable"
// @Router /api/v1/screen-test/runs/{workflowID}/artifacts [get]
func (m *Module) apiRunArtifacts(w http.ResponseWriter, r *http.Request) error {
	page, err := m.RunArtifacts(r.Context(), r.PathValue("workflowID"), r.URL.Query())
	if err != nil {
		return err
	}
	return httpresponse.WriteJSON(w, http.StatusOK, page)
}

// RunArtifactsPage is one page of the run-level artifacts of an orchestration.
type RunArtifactsPage = runArtifactsResponse

// RunArtifacts returns one page of the run-level artifacts of one
// orchestration. The query parameters and errors are those of
// GET /api/v1/screen-test/runs/{workflowID}/artifacts.
func (m *Module) RunArtifacts(ctx context.Context, workflowID string, query url.Values) (RunArtifactsPage, error) {
	if m.resultsStore == nil {
		return RunArtifactsPage{}, &httpresponse.Error{Status: http.StatusServiceUnavailable, Message: "results store not configured"}
	}

	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return RunArtifactsPage{}, badRequest(errors.New("workflowID path segment is required"))
	}

	if err := validateQueryParams(query, "page", "page_size"); err != nil {
		return RunArtifactsPage{}, badRequest(err)
	}

	page, err := queryparam.PositiveInt(query, "page", 1, results.MaxPage)
	if err != nil {
		return RunArtifactsPage{}, badRequest(err)
	}

	pageSize, err := queryparam.PositiveInt(query, "page_size", apiScreenTestDefaultPageSize, results.MaxPageSize)
	if err != nil {
		return RunArtifactsPage{}, badRequest(err)
	}

	if err = m.checkOrchestrationExists(ctx, workflowID); err != nil {
		return RunArtifactsPage{}, err
	}

	result, err := m.resultsStore.GetArtifactsForWorkflow(ctx, workflowID, page, pageSize)
	if err != nil {
		m.logger.Error("failed to query screen test artifacts", "error", err, "workflow_id", workflowID)
		return RunArtifactsPage{}, internalError("failed to query screen test artifacts")
	}

	rows := make([]runArtifactResponse, 0, len(result.Rows))
	for _, a := range result.Rows {
		rows = append(rows, runArtifactResponse{
			ArtifactID:         a.ArtifactID,
			ProducerArtifactID: a.ProducerArtifactID,
			SummaryID:          a.SummaryID,
			ResultID:           a.ResultID,
			ChildRunID:         a.ChildRunID,
			TestName:           a.TestName,
			Name:               artifactFilename(a.Name, a.ArtifactID),
			Type:               a.Type,
			Downloadable:       hasS3Location(a.Location),
			CreatedAt:          a.CreatedAt,
		})
	}

	return RunArtifactsPage{
		Data:       rows,
		TotalCount: result.TotalCount,
		Page:       page,
		PageSize:   pageSize,
		HasMore:    hasMorePages(page, pageSize, len(rows), result.TotalCount, results.MaxPage),
	}, nil
}

// @Summary Get a time-limited download URL for a run-level artifact
// @Description Returns a presigned, read-only URL for one artifact's bytes: the same link the report page redirects to. Fetch it with a plain GET and no Remediation Orchestrator credentials. It is a bearer credential for that single object until expires_at, so treat it like a secret. name is producer-supplied, reduced to a bare file name server-side; choose the output file name yourself rather than building a command from it. The link is valid for one hour. 404 when the artifact is unknown, not yet downloadable, or its artifact_id went stale after a re-ingest; 503 when the instance has no object storage configured.
// @Tags screen-test
// @Produce json
// @Param artifactID path int true "Artifact ID, from /api/v1/screen-test/runs/{workflowID}/artifacts"
// @Success 200 {object} artifactDownloadURLResponse
// @Failure 400 {object} httpresponse.Body "Bad Request"
// @Failure 404 {object} httpresponse.Body "Not Found"
// @Failure 500 {object} httpresponse.Body "Internal Server Error"
// @Failure 503 {object} httpresponse.Body "Service Unavailable"
// @Router /api/v1/screen-test/run-artifacts/{artifactID}/download-url [get]
func (m *Module) apiRunArtifactDownloadURL(w http.ResponseWriter, r *http.Request) error {
	if err := validateQueryParams(r.URL.Query()); err != nil {
		return badRequest(err)
	}

	artifactID, err := strconv.ParseInt(r.PathValue("artifactID"), 10, 64)
	if err != nil {
		return badRequest(errors.New("invalid artifact ID"))
	}

	link, err := m.ArtifactDownloadURL(r.Context(), artifactID)
	if err != nil {
		return err
	}

	// The body is a bearer credential; the archive and proxy responses for the
	// same bytes are marked the same way.
	w.Header().Set("Cache-Control", "private, no-store")
	return httpresponse.WriteJSON(w, http.StatusOK, link)
}

// ArtifactDownloadLink is the presigned read-only URL of one run-level
// artifact, with its file name, method and expiry. The URL is a bearer
// credential until ExpiresAt.
type ArtifactDownloadLink = artifactDownloadURLResponse

// ArtifactDownloadURL returns a presigned read-only URL for one run-level
// artifact. The errors are those of
// GET /api/v1/screen-test/run-artifacts/{artifactID}/download-url.
func (m *Module) ArtifactDownloadURL(ctx context.Context, artifactID int64) (ArtifactDownloadLink, error) {
	if artifactID <= 0 {
		return ArtifactDownloadLink{}, badRequest(errors.New("invalid artifact ID"))
	}

	if m.presignedURLProvider == nil {
		return ArtifactDownloadLink{}, &httpresponse.Error{Status: http.StatusServiceUnavailable, Message: "object storage not configured"}
	}
	if m.resultsStore == nil {
		return ArtifactDownloadLink{}, &httpresponse.Error{Status: http.StatusServiceUnavailable, Message: "results store not configured"}
	}

	artifact, err := m.resultsStore.GetArtifactByID(ctx, artifactID)
	if errors.Is(err, results.ErrArtifactNotFound) {
		return ArtifactDownloadLink{}, &httpresponse.Error{Status: http.StatusNotFound, Message: "artifact not found"}
	}
	if err != nil {
		m.logger.Error("failed to get artifact", "error", err, "artifact_id", artifactID)
		return ArtifactDownloadLink{}, internalError("internal error")
	}
	if !hasS3Location(artifact.Location) {
		return ArtifactDownloadLink{}, &httpresponse.Error{Status: http.StatusNotFound, Message: "artifact download not yet available"}
	}

	// Taken before signing so the reported expiry never overstates the link's life.
	expiresAt := time.Now().UTC().Add(presignedURLExpiry)
	presigned, err := m.presignReadURL(ctx, artifact.Location, presignedURLExpiry)
	if err != nil {
		m.logger.Error("failed to generate presigned URL", "error", err, "artifact_id", artifactID)
		return ArtifactDownloadLink{}, internalError("failed to generate download URL")
	}

	return ArtifactDownloadLink{
		ArtifactID: artifact.ID,
		Name:       artifactFilename(artifact.Name, artifact.ID),
		URL:        presigned.URL,
		Method:     presigned.Method,
		ExpiresAt:  expiresAt,
	}, nil
}

// artifactFilename is the producer-supplied name reduced to a bare file name,
// falling back to artifact-<id> the same way the archive does, so a caller
// always receives something usable.
func artifactFilename(name string, id int64) string {
	if base := fileutil.SafeFilename(name); base != "" {
		return base
	}
	return fmt.Sprintf("artifact-%d", id)
}
