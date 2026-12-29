<a id="maestro-mcp-server-streamable-http"></a>

# Remediation Orchestrator MCP server (Streamable HTTP)

This package exposes an [MCP](https://modelcontextprotocol.io/) server over **Streamable HTTP** using the official [Model Context Protocol Go SDK](https://github.com/modelcontextprotocol/go-sdk). The handler is mounted at `/api/v1/mcp` (and `/api/v1/mcp/`) by the Remediation Orchestrator HTTP server.

## Tool: `recidivist_check`

The node is identified by a single identifier, with optional query-style parameters.

### Request (MCP arguments)

| Parameter            | Type    | Description                                                                 | Default |
|----------------------|---------|-----------------------------------------------------------------------------|---------|
| `identifier`         | string  | Node identifier (e.g. hostname or serial). **Required.**                     | —       |
| `identifier_type`    | string  | How to interpret the identifier: `hostname`, `serial`, or `auto`.            | `auto`  |
| `cluster_id`         | string  | Cluster scope; required in multi-cluster deployments.                      | —       |
| `time_window`        | string  | Lookback as a Go duration (e.g. `72h`, `168h`); `7d` is not accepted.      | Module config |
| `total_failure_threshold`  | integer | Override threshold for total failures in the time window.                   | Module config |
| `repeat_failure_threshold` | integer | Override threshold for same triage class failures.                          | Module config |

### Response (standard `is_recidivist` return type)

JSON body:

```json
{
  "cluster_id": "my-cluster",
  "failure_count": 3,
  "is_recidivist": true,
  "recidivist_id_field": "serial",
  "recidivist_id": "S0123456X7890123",
  "time_window_duration": "72h",
  "total_failure_threshold": 3,
  "failure_history": [
    { "timestamp": "2026-01-18T08:00:00Z", "triage_class": "imex" },
    { "timestamp": "2026-01-19T14:30:00Z", "triage_class": "imex" }
  ],
  "repeat_failure_threshold": 2,
  "repeat_class": "imex"
}
```

Omitted thresholds and `time_window` come from the selected tenant's recidivism config. A check that finds a recidivist increments `maestro_recidivous_host_detected_total`.

## Tool: `recidivist_check_batch`

Batch recidivism check for multiple identifiers in one request. Equivalent to REST `POST /api/v1/recidivist-check/batch`.

### Request (MCP arguments)

| Parameter                  | Type     | Description                                                       | Default       |
|----------------------------|----------|-------------------------------------------------------------------|---------------|
| `identifiers`              | string[] | List of hostnames or serials to check. **Required.**              | —             |
| `identifier_type`         | string   | How to interpret identifiers: `hostname`, `serial`, or `auto`.   | `auto`        |
| `cluster_id`               | string   | Cluster scope.                                                    | —             |
| `time_window`              | string   | Lookback as a Go duration (e.g. `72h`, `168h`); `7d` is not accepted. | Module config |
| `total_failure_threshold`  | integer  | Threshold for total failures in the time window.                  | Module config |
| `repeat_failure_threshold` | integer  | Threshold for same triage class failures.                         | Module config |

### Response

A `results` object: each key is one of the requested identifiers, and each value is the same status shape as `recidivist_check` (e.g. `cluster_id`, `is_recidivist`, `failure_count`, `failure_history`, `total_failure_threshold`, `repeat_failure_threshold`, `repeat_class`).

Example (partial):

```json
{
  "results": {
    "dgx-a100-001": {
      "cluster_id": "my-cluster",
      "is_recidivist": true,
      "recidivist_id_field": "hostname",
      "recidivist_id": "dgx-a100-001",
      "time_window_duration": "72h",
      "total_failure_threshold": 3,
      "failure_history": [],
      "repeat_failure_threshold": 2,
      "repeat_class": "imex"
    },
    "dgx-a100-007": {
      "cluster_id": "my-cluster",
      "is_recidivist": false
    }
  }
}
```

The example is abridged: every value carries all `recidivist_check` fields.

## Tool: `node_registry_lookup`

Look up one node in the caller’s tenant.

### Request (MCP arguments)

| Parameter            | Type   | Description                    | Default |
|----------------------|--------|--------------------------------|---------|
| `hostname`           | string | Hostname to look up.           | —       |
| `datacenter_node_id` | string | Datacenter node ID to look up. | —       |
| `system_name`        | string | System that assigned the ID.   | —       |
| `system_node_id`     | string | Node ID in that system.        | —       |

Supply one selector per request. Use `{"hostname":"worker-17"}`, `{"datacenter_node_id":"serial-17"}`, or a system name and node ID together.

```json
{"system_name":"inventory","system_node_id":"machine-17"}
```

### Response

The registry returns the latest matching record, including system identifiers and sync status.

Lookup by system identifier checks only the latest ID recorded for each node in that system, regardless of sync status. If no node matches, the tool returns a not-found error. If several nodes match, the error lists up to 10 datacenter node IDs so you can retry with a single `datacenter_node_id`. When more than 10 nodes match, the error also gives the total count.

- **Node fields:** `tenant_uuid`, `datacenter_node_id`, `hostname`, `ip`, `tags`, `categories`, `version` and `updated_at`.
- **identifiers:** The ID of the node in each system, keyed by system name. Each identifier has `datacenter_node_id`, `system_name`, `system_node_id`, `updated_at` and `version`.
- **sync:** `status` is `current`, `stale` or `unknown`. `last_synced_at` and `synced_by` are present only when they have a value.

## Tool: `node_registry_list`

List the nodes in the node registry of the caller’s tenant, sorted by `hostname`. When `sync_status` is `any`, the result has the current nodes first, sorted by `hostname`, and then the `stale` and `unknown` nodes, sorted by `hostname`. The tool reads the same data as `GET /api/v1/noderegistry/nodes`, with the same parameters, limits and errors.

### Request (MCP arguments)

| Parameter            | Type     | Description                                                                 | Default   |
|----------------------|----------|-----------------------------------------------------------------------------|-----------|
| `hostname`           | string[] | Hostnames to include (exact match).                                         | —         |
| `datacenter_node_id` | string[] | Datacenter node IDs to include (exact match).                               | —         |
| `system_name`        | string   | System of the `system_node_id` values, for example `slurm`.                 | —         |
| `system_node_id`     | string[] | Node IDs in that system (exact match). Supply it with `system_name`.        | —         |
| `tags`               | string[] | A node matches when it has all of these tags.                               | —         |
| `categories`         | string[] | A node matches when it has one or more of these categories.                 | —         |
| `sync_status`        | string   | `current`, `stale`, `unknown` or `any`.                                     | `current` |
| `page`               | integer  | Page number, from 1 to 10000.                                               | 1         |
| `page_size`          | integer  | Number of nodes on one page, from 1 to 200.                                 | 100       |

The tool sends a list parameter to the route as one comma-separated value. A list item cannot contain a comma.

### Response

One page: `data`, `total_count`, `page`, `page_size` and `has_more`. Each item in `data` is one node registry record: the node fields, `identifiers` and `sync`. When `has_more` is `true`, increase `page` by 1 to get the next page.

`stale` nodes are nodes that the most recent registry sync did not report. The registry keeps them. The registry has only the nodes that the registry sync of the tenant reports, so it can have fewer nodes than Slurm. An empty result with no filter can show that the registry sync did not run on the tenant.

## Tool: `node_history`

Get node history (breakfix and state events for a single node).
### Request (MCP arguments)

| Parameter               | Type    | Description                                                                 | Default |
|-------------------------|---------|-----------------------------------------------------------------------------|---------|
| `identifier`            | string  | Node identifier (hostname or serial). **Required.**                         | —       |
| `identifier_type`       | string  | How to interpret the identifier: `hostname`, `serial`, or `auto`.          | `auto`  |
| `lookback_days`         | integer | Number of days to look back.                                                | 7       |
| `cluster_id`            | string  | Filter by cluster.                                                          | —       |
| `include_tickets`       | boolean | Include ticket information.                                                | false   |
| `include_diagnostics`   | boolean | Include diagnostic results.                                                | false   |
| `include_failure_details` | boolean | Include raw failure data from the DB in the response.                    | false   |
| `as_of_time`            | string  | Optional ISO 8601 timestamp: return history as of this time.               | —       |

### Response

JSON body: `host_name`, `serial_number`, `cluster_id`, `current_state`, `history_window` (first_seen, last_seen from actual events; lookback_days), `events` (list of event strings), `summary` (total_breakfix_entries = count of ENTERED_BREAKFIX in window, time_in_breakfix_hours, is_recidivist), `recent_tickets`, `diagnostics`, `failure_details`, `hostname_history`.

Conditional fields (included only when the corresponding request flag is true):

| Field             | When included              |
|-------------------|----------------------------|
| `recent_tickets`  | `include_tickets` is true (default false)  |
| `diagnostics`     | `include_diagnostics` is true (default false) |
| `failure_details` | `include_failure_details` is true (default false)

The identifier must contain a non-whitespace character. When the recidivism module is available, the summary applies the selected tenant's recurrence thresholds to the requested lookback window. `cluster_id` is an optional filter within the selected tenant. When recurrence uses a configured stable ID, the summary resolves that ID before the end of the requested window. If the latest-event lookup or recurrence check fails, the tool reports an error for that node. Reading a history summary does not increment the detection counter.

## Tool: `node_history_batch`

Get breakfix and state history for multiple nodes in one request. Equivalent to `POST /api/mcp/node-history/batch`. Supports partial success: results array for successful lookups, errors array for failed ones.

### Request (MCP arguments)

| Parameter             | Type     | Description                                                      | Default |
|-----------------------|----------|------------------------------------------------------------------|---------|
| `identifiers`         | string[] | List of node identifiers (hostnames or serials). **Required.**   | —       |
| `identifier_type`     | string   | How to interpret identifiers: `hostname`, `serial`, or `auto`.   | `auto`  |
| `lookback_days`       | integer  | Number of days to look back.                                     | 7       |
| `cluster_id`          | string   | Filter by cluster.                                               | —       |
| `include_tickets`     | boolean  | Include ticket information.                                     | false   |
| `include_diagnostics`     | boolean  | Include diagnostic results.                                     | false   |
| `include_failure_details` | boolean  | Include raw failure data from the DB in the response.            | false   |
| `as_of_time`             | string   | Optional ISO 8601 timestamp: history as of this time.            | —       |

### Response

- **results:** Array of `{ "identifier", "identifier_type", "data" }` where `data` is the same shape as single-node `node_history`.
- **errors:** Array of `{ "identifier", "error" }` for identifiers that could not be resolved.

Each identifier is evaluated using the selected tenant’s modules and history.

## Tool: `node_status`

Get the most recent history events of one node, newest first. The tool reads the same records as `GET /api/v1/history/query?hostname=<node_id>&sort_by=occurred_at&sort_order=desc`.

### Request (MCP arguments)

| Parameter | Type    | Description                                     | Default |
|-----------|---------|-------------------------------------------------|---------|
| `node_id` | string  | Node hostname. **Required.**                    | —       |
| `limit`   | integer | Number of events to return, from 1 to 100.      | 20      |
| `offset`  | integer | Number of newer events to skip.                 | 0       |

### Response

- **node_id:** The requested hostname.
- **events:** The history events, newest first. Each event has `id`, `created_at`, `occurred_at`, `hostname` and `event_type`. An event can also have `workflow_id`, `run_id`, `tags`, `breakfix_id` and `cluster_id`. The event includes these fields only when they have a value. The list is empty when the node has no history.
- **more:** `true` when the node has older events.
- **next_offset:** The `offset` for the next page. It is present only when `more` is `true`.

The tool has no time window: page with `offset` to read the full history of the node.

## Tool: `workflow_timeline`

Get the timeline of one workflow run in execution order: function calls, activities, child workflows and errors. The tool replays the run in the same way as `GET /api/v1/script/debug?workflow_id=<workflow_id>&run_id=<run_id>`. Use the `workflow_id` and `run_id` of a node history event.

### Request (MCP arguments)

| Parameter         | Type     | Description                                                              | Default    |
|-------------------|----------|--------------------------------------------------------------------------|------------|
| `workflow_id`     | string   | Workflow ID. **Required.**                                               | —          |
| `run_id`          | string   | Run ID.                                                                  | latest run |
| `event_types`     | string[] | Return only these event types (see below).                               | all types  |
| `prints_only`     | boolean  | Return only the `print()` calls of the script. Do not use with `event_types`. | false |
| `include_details` | boolean  | Include the arguments, results and other details of each event.          | false      |
| `limit`           | integer  | Number of events to return, from 1 to 1000.                              | 100        |
| `offset`          | integer  | Number of events to skip.                                                | 0          |

The event types are `FunctionCall`, `FunctionReturn`, `FunctionError`, `ActivityStart`, `ActivityComplete`, `ActivityFail`, `ChildWorkflowStart`, `ChildWorkflowComplete`, `ChildWorkflowFail` and `OnFailureHandlerStarted`.

### Response

- **Workflow metadata:** `workflow_id`, `run_id` and `status`. The response can also have `workflow_type`, `start_time`, `close_time`, `script_id` and `script_name`. The response includes these fields only when they have a value.
- **total_events:** The number of events that match `event_types` or `prints_only`.
- **events:** One page of events. Each event has `sequence_id` and `type`. An event can also have `timestamp`, `name` (function, activity or child workflow type), `message` (the text of a `print()` call), `error`, `start_sequence_id` (the event that started this one), `child_workflow_id` and `child_run_id`. The event includes these fields only when they have a value. `details` is present only when `include_details` is true.
- **more:** `true` when more events match after this page.
- **next_offset:** The `offset` for the next page. It is present only when `more` is `true`. For the next page, send `next_offset` as `offset`, the `run_id` of the response as `run_id`, and the same `event_types` and `prints_only`. If you do not send `run_id`, the next page can come from a newer run. If you change `event_types` or `prints_only`, the next page can skip or repeat events.

A `print()` call in a script runs the `builtins/print` activity. Its `ActivityStart` event has the printed text in `message`. With `prints_only`, the tool returns only these events, so `total_events` is the number of `print()` calls in the run.

The events of one response are at most 256 KB. A page ends before an event that does not fit, so it can hold fewer than `limit` events. A single event that is larger than 256 KB is returned alone. Each call replays the run again, so a large run takes time on each page.

## Validation tools

The validation tools read the screen test data of the `screentest` module. They are available only when the tenant loads this module. Each tool reads the same data as one REST route, with the parameters, limits and errors of that route. Some tools add parameters, limits and errors. `validation_metrics_catalog` has `names_only` and `test_name`. `validation_metrics_data` has `include` and `max_scatter_points`. The two metrics tools have a size limit.

| Tool | REST route | Parameters |
|------|------------|------------|
| `validation_runs` | `GET /api/v1/screen-test/runs` | `script_name`, `entrypoint_name`, `requested_by`, `tags`, `workflow_id` (lists), `run_id`, `sort_dir`, `page`, `page_size` (1 to 250) |
| `validation_test_results` | `GET /api/v1/screen-test/test-results` | `host_status`, `tags` (lists), `datacenter_node_id`, `workflow_id`, `child_run_id`, `from`, `to`, `sort`, `sort_dir`, `page`, `page_size` (1 to 200) |
| `validation_run_summaries` | `GET /api/v1/screen-test/runs/{workflow_id}/summaries` | `workflow_id` (required), `page`, `page_size` (1 to 200) |
| `validation_run_failures` | `GET /api/v1/screen-test/runs/{workflow_id}/failures` | `workflow_id` (required), `page`, `page_size` (1 to 200) |
| `validation_node_groups` | `GET /api/v1/screen-test/runs/{workflow_id}/node-groups` | `workflow_id` (required), `phase_number`, `page`, `page_size` (1 to 200) |
| `validation_node_group_run` | `GET /api/v1/screen-test/node-group-runs/{run_id}` | `run_id` (required) |
| `validation_artifacts` | `GET /api/v1/screen-test/runs/{workflow_id}/artifacts` | `workflow_id` (required), `page`, `page_size` (1 to 200) |
| `validation_artifact_download_url` | `GET /api/v1/screen-test/run-artifacts/{artifact_id}/download-url` | `artifact_id` (required) |
| `validation_metrics_catalog` | `GET /api/v1/screen-test/metrics/catalog` | `names_only`, `test_name` |
| `validation_metrics_data` | `GET /api/v1/screen-test/metrics/data` | `test_name`, `metric_name`, `from`, `to` (required), `node_filter`, `tags` (list), `hw_config`, `sw_config`, `include` (list), `max_scatter_points` (1 to 5000) |

The tool sends a list parameter to the route as one comma-separated value. A list item cannot contain a comma. The default `page` is 1 and the default `page_size` is 100.

### Response

`validation_node_group_run` returns `workflow_id` and `child_run_id`. `validation_artifact_download_url` returns `artifact_id`, `name`, `url`, `method` and `expires_at`. The metrics tools return the fields in the next paragraphs. The other tools return one page: `data`, `total_count`, `page`, `page_size` and `has_more`. The rows in `data` have the same fields as the REST route. When `has_more` is `true`, increase `page` by 1 to get the next page.

The `url` of `validation_artifact_download_url` is a presigned bearer credential for one object. It is valid for one hour. The tool-call logs do not contain it. The tool does not download the artifact. The computer that downloads the artifact must have access to the object-store host.

An empty page from `validation_test_results`, `validation_run_summaries` or `validation_run_failures` does not show that an orchestration was healthy. A validator that fails during setup records its error only on the node groups.

`validation_metrics_catalog` returns `test_metrics` and `lookback_days`, as the REST route does. With `test_name`, `test_metrics` has only that test. With `names_only`, the tool returns `test_names` and `lookback_days`. `validation_metrics_data` returns `unit` and only the sections in `include`: `stats`, `trend_buckets`, `hist_buckets`, `box_buckets` and `scatter_points`. The default is `stats` and `trend_buckets`. With `scatter_points`, the result also has `scatter_points_total` and `scatter_points_truncated`. The tool keeps the oldest points, at most `max_scatter_points` (default 500).

The JSON text of a metrics result is at most 128 KB. The data tool removes the newer scatter points when the result would be larger, and sets `scatter_points_truncated` to `true`. If the result without scatter points is larger than 128 KB, the tool returns an error. Then use a shorter window or fewer sections. If the catalog is larger than 128 KB, the catalog tool returns an error. Then set `names_only` to get the test names. Then set `test_name` to get the metric names of one test.

## Transport

The server uses the SDK's **Streamable HTTP** transport (SSE + JSON-RPC). Connect with any MCP client that supports Streamable HTTP:

```text
https://<maestro-host>/api/v1/mcp
```

<a id="usage-in-maestro"></a>

## Usage in Remediation Orchestrator

Create the server where other servers are constructed and call `RegisterRoutes` with the authorized mux:

```go
mcpServer := mcpserver.NewMcpServer(reg)
// ...
mcpServer.RegisterRoutes(authMux)
```

This registers the MCP handler at `/api/v1/mcp` and `/api/v1/mcp/`, both scoped to `rbac.ScopeMCPRead`. For tests, `NewStreamableHTTPHandler()` returns the raw `http.Handler` without route registration.

## Dependency

- [github.com/modelcontextprotocol/go-sdk](https://github.com/modelcontextprotocol/go-sdk) (official MCP Go SDK).

## Tenancy

On multitenant instances each tenant's mux carries its own MCP handler, wired to that tenant's module instances (built in `moduleloader.BuildHTTPMuxFromTOML`, cached by tenant and config ref). Sessions are therefore tenant-isolated by construction, and the session guard additionally binds each session to the identity that initialized it, with an idle expiry that slides on use. A request naming no tenant resolves the default tenant at the boundary, so bare clients keep working. Single-tenant deployments register one boot-time server from the static module set, as before.

Tools register only when their backing module is loaded, so `tools/list` reflects the tenant's module set; calling a tool the tenant does not have reports it as unknown. Because the handler is cached by tenant and config ref, editing a tenant's config builds a new handler with a new session table: in-flight MCP conversations on that tenant get "session not found" and must re-initialize. That is accepted behavior, matching how the tenant's HTTP routes rebuild on config change.

The MCP route authorizes the selected tenant before building its HTTP mux. Routing uses the tenant UUID chosen for authorization. A request carrying an unknown session ID cannot cause a cold tenant's modules to be built.

Run `bazel test //integration:mcp_tenant_isolation_test` to exercise all four tools, including access denials and session reuse, against seeded PostgreSQL records.

## Observability

For each `tools/call` request the MCP SDK dispatches, the server writes one `mcp tool call` log entry, increments a counter, and records the call duration. Other MCP methods and requests rejected before dispatch, such as malformed JSON, produce no tool-call telemetry. Logs and metrics omit tool arguments, results, and error text.

### Tool-call logs

Successful calls log at Info with `outcome=ok`. Unknown tools, invalid tool arguments, and tool errors log at Warn with `outcome=error`. The outcome covers the whole call. For example, a successful `node_history_batch` call logs `ok` even when individual lookups fail.

| Other log fields | Meaning |
| --- | --- |
| `tool` | Registered tool name, or `unknown`. |
| `requested_tool` | For an unknown tool, the name the client sent (up to 64 bytes). Omitted when empty. |
| `caller` | Email from the session's `initialize` request, falling back to subject, client ID, then `anonymous`. |
| `tenant_id`, `tenant_uuid` | Tenant ID and primary tenant UUID from the same request. Each is empty when unavailable. |
| `duration` | Elapsed time including tool lookup, argument validation, and execution. JSON logs use nanoseconds. Text logs use Go durations such as `25ms`. |

A caller identified only by client ID appears as `anonymous` in the authorization audit log.

### Tool-call metrics

| Metric | What it measures |
| --- | --- |
| `remediation_orchestrator_mcp_tool_calls_total` | Number of completed calls. |
| `remediation_orchestrator_mcp_tool_call_duration_seconds` | Histogram of call durations in seconds. |

Both metrics use `tool` and `outcome` attributes. All unregistered names share `tool=unknown`. The service adds `tenant` when the session has a tenant.
