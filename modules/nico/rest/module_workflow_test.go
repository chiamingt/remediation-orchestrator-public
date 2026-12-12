// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nicorest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/workflowtest"
)

type dataHallRESTFixture struct {
	name         string
	machineCount int
	server       *httptest.Server
	pages        chan int
	updates      chan map[string]any
	pageAttempts atomic.Int32
}

func newDataHallRESTFixture(t *testing.T, name string, machineCount int, message string) *dataHallRESTFixture {
	t.Helper()
	fixture := &dataHallRESTFixture{
		name:         name,
		machineCount: machineCount,
		pages:        make(chan int, max(1, machineCount)),
		updates:      make(chan map[string]any, 1),
	}
	fixture.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer workflow-test-token" {
			t.Errorf("missing bearer authentication: method=%s path=%s user_agent=%q", r.Method, r.URL.Path, r.UserAgent())
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test-org/nico/machine":
			query := r.URL.Query()
			if query.Has("siteId") || query.Has("data_hall") || query.Has("retry") || query.Get("includeMetadata") != "false" || query.Get("pageSize") != "1" || query.Get("orderBy") != "ID_ASC" {
				t.Errorf("%s: unexpected pagination/filter query: %v", name, query)
			}

			if fixture.pageAttempts.Add(1) == 1 {
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}

			number, err := strconv.Atoi(query.Get("pageNumber"))
			if err != nil || number < 1 || number > max(1, machineCount) {
				http.Error(w, "unexpected page", http.StatusBadRequest)
				return
			}
			fixture.pages <- number
			w.Header().Set("X-Pagination", fmt.Sprintf(`{"pageNumber":%d,"pageSize":1,"total":%d,"orderBy":"ID_ASC"}`, number, machineCount))
			if machineCount == 0 {
				fmt.Fprint(w, `[]`)
				return
			}
			fmt.Fprintf(w, `[{"id":%q,"machineCapabilities":[{"type":"CPU","count":9007199254740993}]}]`, fmt.Sprintf("%s-machine-%d", name, number))

		case r.Method == http.MethodPatch && r.URL.Path == "/v2/org/test-org/nico/machine/"+name+"-machine-1":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				http.Error(w, "invalid JSON", http.StatusBadRequest)
				return
			}
			if r.Header.Get("Content-Type") != "application/json" {
				t.Error("update body was not sent as JSON")
			}
			fixture.updates <- body
			fmt.Fprintf(w, `{"id":%q,"maintenanceMessage":%q}`, name+"-machine-1", message)

		default:
			t.Errorf("%s: unexpected REST request: %s %s", name, r.Method, r.URL.Path)
			http.Error(w, "unexpected REST request", http.StatusNotFound)
		}
	}))
	t.Cleanup(fixture.server.Close)

	return fixture
}

func TestModuleWorkflowListsAllDataHallsAndMachines(t *testing.T) {
	for _, test := range []struct {
		name        string
		firstCount  int
		secondCount int
	}{
		{name: "multiple pages in both halls", firstCount: 5, secondCount: 2},
		{name: "empty first hall", firstCount: 0, secondCount: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			testModuleWorkflowAcrossDataHalls(t, test.firstCount, test.secondCount)
		})
	}
}

func testModuleWorkflowAcrossDataHalls(t *testing.T, firstCount, secondCount int) {
	t.Helper()
	const message = "scheduled maintenance"
	var mints atomic.Int32
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || username != "test-client" || password != "test-credential" {
			t.Error("invalid OAuth client credentials")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		if r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("scope") != "carbide" {
			t.Errorf("unexpected token grant: %v", r.Form)
		}
		mints.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"access_token":"workflow-test-token","token_type":"Bearer","expires_in":3600}`)
	}))
	defer tokenServer.Close()

	halls := []*dataHallRESTFixture{
		newDataHallRESTFixture(t, "test-hall", firstCount, message),
		newDataHallRESTFixture(t, "other-hall", secondCount, message),
	}

	directory := t.TempDir()
	secretPath := filepath.Join(directory, "client-secret")
	if err := os.WriteFile(secretPath, []byte("test-credential"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("NICOREST_TEST_BASE_URL", halls[0].server.URL)
	t.Setenv("NICOREST_TEST_OTHER_BASE_URL", halls[1].server.URL)
	t.Setenv("NICOREST_TEST_TOKEN_URL", tokenServer.URL)
	t.Setenv("NICOREST_TEST_CLIENT_SECRET", secretPath)

	environment := workflowtest.New(t, http.NotFoundHandler())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	workflow, err := environment.StartWorkflow(ctx,
		"module_workflow.star",
		"test_nicorest_pagination",
		map[string]any{"maintenance_message": message},
	)
	if err != nil {
		t.Fatalf("start REST workflow: %v", err)
	}

	observation, err := environment.AwaitWorkflow(ctx, "module_workflow.star", "test_nicorest_pagination", workflow)
	if err != nil {
		t.Fatalf("await REST workflow: %v", err)
	}
	if observation.Status != "WORKFLOW_EXECUTION_STATUS_COMPLETED" {
		t.Fatalf("workflow status=%s", observation.Status)
	}

	var result struct {
		Machines []struct {
			ID string `json:"id"`
		} `json:"machines"`
		Updated struct {
			ID                 string `json:"id"`
			MaintenanceMessage string `json:"maintenanceMessage"`
		} `json:"updated"`
		CountExact string `json:"count_exact"`
		Pagination map[string]struct {
			PageNumber int  `json:"page_number"`
			HasNext    bool `json:"has_next"`
		} `json:"pagination"`
	}
	if err := json.Unmarshal(observation.QueryResult, &result); err != nil {
		t.Fatalf("decode workflow result %s: %v", observation.QueryResult, err)
	}
	if len(result.Machines) != firstCount+secondCount {
		t.Fatalf("retrieved %d machines, want %d", len(result.Machines), firstCount+secondCount)
	}
	if len(result.Pagination) != len(halls) {
		t.Fatalf("pagination covers %d halls, want %d", len(result.Pagination), len(halls))
	}

	var updateHall *dataHallRESTFixture
	index := 0
	for _, hall := range halls {
		if updateHall == nil && hall.machineCount > 0 {
			updateHall = hall
		}
		for number := 1; number <= hall.machineCount; number++ {
			wantID := fmt.Sprintf("%s-machine-%d", hall.name, number)
			if machine := result.Machines[index]; machine.ID != wantID {
				t.Errorf("unexpected machine at %d: got %s, want %s", index, machine.ID, wantID)
			}
			index++
		}

		pageCount := max(1, hall.machineCount)
		if attempts := hall.pageAttempts.Load(); attempts != int32(pageCount+1) {
			t.Errorf("%s: page attempts = %d, expected %d including one retry", hall.name, attempts, pageCount+1)
		}
		pagination, ok := result.Pagination[hall.name]
		if !ok || pagination.PageNumber != pageCount || pagination.HasNext {
			t.Errorf("%s: final pagination=%+v, present=%t", hall.name, pagination, ok)
		}
		if len(hall.pages) != pageCount {
			t.Fatalf("%s: received %d page requests, want %d", hall.name, len(hall.pages), pageCount)
		}
		for number := 1; number <= pageCount; number++ {
			if page := <-hall.pages; page != number {
				t.Errorf("%s: page=%d, want %d", hall.name, page, number)
			}
		}
	}

	// The query API decodes generic JSON numbers as float64. The fixture checks
	// the exact integer in Starlark and returns its string form for this assertion.
	if result.CountExact != "9007199254740993" {
		t.Errorf("Starlark integer lost precision: %q", result.CountExact)
	}
	if result.Updated.ID != updateHall.name+"-machine-1" || result.Updated.MaintenanceMessage != message {
		t.Errorf("update result=%+v", result.Updated)
	}
	for _, hall := range halls {
		if hall != updateHall {
			if len(hall.updates) != 0 {
				t.Errorf("update reached %s instead of %s", hall.name, updateHall.name)
			}
			continue
		}
		select {
		case body := <-hall.updates:
			if body["maintenanceMessage"] != message || body["setMaintenanceMode"] != true {
				t.Errorf("unexpected update body: %v", body)
			}
		default:
			t.Error("REST server did not receive the update")
		}
	}
	if mints.Load() != 1 {
		t.Errorf("token mints=%d, want one cached token", mints.Load())
	}
}
