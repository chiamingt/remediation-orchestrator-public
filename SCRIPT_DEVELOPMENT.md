# Getting started with Script Development

Scripts are the fundamental units of operation for Remediation Orchestrator. They are intended to be small, re-usable segments of functionality that bind together several external services in a deterministic way. These scripts allow engineers to rapidly develop, iterate, and deploy complex datacenter automation tasks with minimal overhead.

## Best Practices

When structuring a Remediation Orchestrator script, keep the following characteristics in mind.

A good Remediation Orchestrator script is:

* **Concise**: Keep your script focused on the specific business logic required for the task at hand. Aim for a short and straightforward implementation.
* **Focused on Business Logic**: Keep your script focused on the business logic of the workflow, and let the underlying libraries and runtime handle the heavy lifting.
* **Single-Purpose**: Write each script to perform a single, well-defined task. Avoid overly complex or general-purpose scripts.

## An example script

The following is an example script:

```starlark
def create_ticket_then_run_command(summary, details, node_id):
    """create_ticket_then_run_command creates a ticket, then runs a command on a node

    Args:
        summary: string, a summary of the issue
        details: string, more details of the issue
        node_id: string, the node ID to run the command on

    Returns:
        dict: returns a dict including the created jira key and the command output
    """
    created_ticket = jira.open("example").workitem("", create = [
        messaging.field("project", "DEMO"),
        messaging.field("issuetype", "Bug"),
        messaging.field("summary", summary),
        messaging.field("description", details),
    ])
    command_result = command.execute(node_id, "nvidia-smi", timeout = "2m")
    return {
        "key": created_ticket.key,
        "command_output": command_result.stdout,
    }

register_workflow(create_ticket_then_run_command)
```

This script defines a function that takes in three arguments, and then uses those arguments to make calls out to the `jira` module and to the `command` module. Remediation Orchestrator handles the complex details of creating a Jira ticket, and executing a command on the target node over SSH, including retrying failures. At the end of the script, `register_workflow(create_ticket_then_run_command)` makes the `create_ticket_then_run_command` function in the script available to be interacted with by the outside world via HTTP calls.

* **Note:** that the docstring is required, since there is currently no other feasible way of adding the type information that Remediation Orchestrator needs to operate. If you are passing args to the function adding `Args` tag like example above is necessary, also if you are returning values from the function add `Returns` tag like the example above, supported return types are `dict, list, tuple, int, int64, float, float64, bool, string`.

## Using `load()` to share code between scripts

Scripts can import functions and values from other scripts using `load()`:

```starlark
load("tools.star", "classify_value")
load("shared_test.star", "add", "TEST_VALUE")

def my_workflow():
    """Workflow that uses loaded symbols."""
    result = add(3, 4)
    classification = classify_value(result)
    print(classification)

register_workflow(my_workflow)
```

### Rules

- Script names are paths from the tenant's `scripts/` folder, such as `plans/network/healthcheck.star`. They end in `.star` and contain exactly one period.
- `load()` must appear at the top level (not inside functions).
- Loaded scripts run in isolation — they cannot mutate the importing script's state.
- Private symbols (names starting with `_`) cannot be loaded.
- Circular dependencies are detected and rejected.

### How dependencies are resolved

- **Bundle validation** resolves dependencies within the complete set of scripts for the tenant.
- **Inside workflows** (Temporal execution): all `load()` dependencies are pre-resolved at workflow start via the `resolve_dependency_scripts` activity. Dynamic fetches are not allowed inside workflows.

### Deploy scripts together

Use [tenant bundles](docs/docs/guides/script-development.md#deploy-scripts-together)
to deploy scripts and their `load()` dependencies together. The server validates
the resulting bundle before activating it.

### Blue-green deployment

Blue-green routing applies only to the root script. Each bundle release pins imported scripts to the revisions used during validation. See [blue-green.md](sdk/scriptworkflow/blue-green.md) for details.

## Running the example script locally

In order to run this example script locally, there are a few steps needed.

### Adding the script to the proper folder

Upon startup, Remediation Orchestrator will automatically load the scripts in the `scripts` folder. So to begin, create a file named `maestro_play.star` and place it inside `scripts/maestro_play.star`. This file should contain the example script above.

<a id="configuring-local-maestro"></a>

### Configuring local Remediation Orchestrator

When running locally, Remediation Orchestrator is configured via `config_files/local_config.toml`. [config/README.md](config/README.md) describes the file format. To simplify the setup, **only** include the modules that are used by the script you are testing. For the example script above, which uses the jira and command modules, change the contents of this file to the following.

```toml
csp = "local"
datacenter = "local"

# maestro_play.star uses the jira module and the command module (over SSH), so we configure those (and only those)

[modules.jira.connections.example]
url = "https://jira.example.com"
authentication.basic.username = "jira-user@example.com"
authentication.basic.password = "{env:JIRA_TOKEN}"

[modules.command]
execution_method = "ssh"
default_timeout = "2m"

[modules.ssh]
user = "your-ssh-user"
allow_insecure_host_key = true
```

Note that this config requires the `JIRA_TOKEN` environment variable to be set in order for Remediation Orchestrator to start without errors. If it isn't set, Remediation Orchestrator will fail to start. This is why it is suggested to only include the configuration for modules used by the tested script.

<a id="running-local-maestro"></a>

### Running local Remediation Orchestrator

1) Change directory into the root of your checkout of the repository.
2) Start Remediation Orchestrator's dependencies by running `docker compose -f ./docker-compose.yml up`.
3) (Optional) If you want add scripts from a directory to the store at startup, set the `MAESTRO_LOAD_SCRIPTS_FROM_FOLDER` environment variable to point to your scripts directory. This will be relative to the directory where you start Remediation Orchestrator.  Eg, `export MAESTRO_LOAD_SCRIPTS_FROM_FOLDER=scripts`
4) Start Remediation Orchestrator by running `bazel run //cmd/maestro`.

Please note that the scripts from the MAESTRO_LOAD_SCRIPTS_FROM_FOLDER directory will be copied into the database.  Removing the script from this directory will NOT remove it from the database.  You'll need to call the API manually to remove it.

<a id="running-the-entrypoint-in-the-maestro-script"></a>

### Running the entrypoint in the Remediation Orchestrator script

```sh
curl -X POST localhost:6787/api/v1/script/maestro_play.star/create_ticket_then_call_runbook -d '{"summary": "test ticket! please ignore!", "details": "the details of the ticket", "serial": "S123456789"}'
```

(If you're following along, look at the logs to see what the key is of the created ticket, and delete it in Jira!)

<a id="getting-the-response-from-the-maestro-script"></a>

### Getting the response from the Remediation Orchestrator script

## Return value from workflow/ query value
You can use Remediation Orchestrator's query functionality to inspect running or completed workflows and retrieve values from your script.

#### Pass query function in your script
Sometimes you may want to save state from your script, for example in external storage, and query it later. Pass a separate query function as an argument to your script's entrypoint function, then use the orchestrator's query functionality to retrieve the value.

```starlark
def queryFunc():
    return "queryResult"

register_workflow(myFunction, query=queryFunc)
```

#### Return value from your main function

Use `any` in a workflow's `Returns:` section for module-defined result objects or heterogeneous values. Explicit primitive return types continue to be checked when querying results.
You may want to return value from your main func.

```starlark
def returnFunc():
    """This function returns a dict for test.

  	Returns:
    	dict:result of the function.
    """
    print("I am return func")

    # Create a hardcoded dictionary
    result = {
        "stringKey": "value1",
        "intKey": 1234,
		"floatKey": 1.12,
        "boolKey": True
    }

    return result

register_workflow(returnFunc)
```
* **Note:** If you return values from your fucntion, its necessary to add stringdoc like above including `Returns` tag with expected type. Remediation Orchestrator's parsing logic will validate your actual return type against the type mentioned in the stringdoc. Supported return types include `dict, list, tuple, int, int64, float, float64, bool, string`.
#### Query return value
If you use either of above 2 options to expose values from workflow to the script caller, you can use Remediation Orchestrator's GET query api to query the value.

```sh
# script_name: Name of your script
# function_name: Pass name of your functionm you want to query value from, if you  are querying value from main function then pass main function's name or pass explicit query function's name.
# workflow_id: Mandatory param
# run_id : Optional param, if you don't pass runId Remediation Orchestrator will default to latest run of workflow.

curl -X GET localhost:6787/api/v1/script/<script_name>/<function_name>/workflow/query?workflow_id=ad9df5b7-3830-403f-9429-789b2ad4afa8&run_id=b3fa4cef-2c7b-4df1-945f-a45f98d883de

```

Output of this API is string dictionary, with these fields
* workflow_id : WorkflowId you passed
* run_id : RunId you passed
* status : Status of the workflow e.g. WORKFLOW_EXECUTION_STATUS_COMPLETED / WORKFLOW_EXECUTION_STATUS_RUNNING etc.
* queryResult : Query result in JSON String form
* E.g. result
 ```json
 {
  "queryResult": {
    "boolKey": true,
    "floatKey": 1.12,
    "stringKey": "value1",
    "intKey": 1234
  },
  "run_id": "b3fa4cef-2c7b-4df1-945f-a45f98d883de",
  "status": "WORKFLOW_EXECUTION_STATUS_COMPLETED",
  "workflow_id": "ad9df5b7-3830-403f-9429-789b2ad4afa8"
}
 ```

* **Note:** If you are querying return value from main function, you can only query it only when workflow is completed, or else you will encounter an error, since the query handler will be executed only at the end. In order to verify workflow status you can poll on separate status GET API. If you query explicit query function you can call GET API on it at anytime.

#### Query status of workflow
```sh
# script_name: Name of your script
# workflow_id: Mandatory param
# run_id : Optional param, if you don't pass runId Remediation Orchestrator will default to latest run of workflow.

curl -X GET localhost:6787/api/v1/script/<script_name>/workflow/status?workflow_id=ad9df5b7-3830-403f-9429-789b2ad4afa8&run_id=b3fa4cef-2c7b-4df1-945f-a45f98d883de

```

Output of this API is string dictionary, with these fields
* workflow_id : WorkflowId you passed
* run_id : RunId you passed
* status : Status of the workflow e.g. WORKFLOW_EXECUTION_STATUS_COMPLETED / WORKFLOW_EXECUTION_STATUS_RUNNING etc.
* E.g. result
 ```json
 {
  "run_id": "b3fa4cef-2c7b-4df1-945f-a45f98d883de",
  "status": "WORKFLOW_EXECUTION_STATUS_COMPLETED",
  "workflow_id": "ad9df5b7-3830-403f-9429-789b2ad4afa8"
 }
 ```

<a id="deploying-to-maestro"></a>

### Deploying to Remediation Orchestrator

Use [tenant bundles](docs/docs/guides/script-development.md#deploy-scripts-together)
to deploy scripts. After the first bundle activation, the tenant no longer
accepts single-script uploads or deletions. To remove a script,
[edit the current bundle](docs/docs/guides/script-development.md#remove-a-script-from-a-bundle).

Before the first bundle activation, you can use the legacy single-script
endpoint. This example uploads `greet.star` from the current directory.
It assumes your deployment accepts NVProxy tokens and that you set
`MAESTRO_URL` to its base URL and `TOKEN` to a token with `script:write`.

```bash
curl --fail -X POST "$MAESTRO_URL/api/v1/script/greet.star" \
  -H "X-Nvproxy-Auth-Token: $TOKEN" \
  --data-binary @greet.star
```

<a id="an-overview-of-the-web-pages-available-when-running-maestro"></a>

## An overview of the web-pages available when running Remediation Orchestrator

(Assuming that you're developing in a VM, you will need to ensure that ports 3000, 6787, and 8080 are forwarded to your local machine so that you can access them via browser)

<a id="maestro-ui"></a>

#### Remediation Orchestrator UI

By going to `localhost:6787` in a browser, you can get some information about Remediation Orchestrator. This is not currently very helpful for a script developer, but you can navigate to the "Scripts" section to see what version of what script is currently loaded.

![Remediation Orchestrator UI](media/maestro_ui.png)

#### Temporal UI

By going to `localhost:8080` in a browser, you can see the Temporal UI. This will probably be the most helpful UI for a script developer, as you can get detailed information on exactly what happened during the execution of the script, including any errors.

![Temporal Homepage](media/temporal_home.png)
![Temporal Details 1](media/temporal_details_1.png)
![Temporal Details 2](media/temporal_details_2.png)

#### Grafana UI

Finally, by going to `localhost:3000` in a browser, you can see a Grafana UI. When running locally, Remediation Orchestrator sends traces and metrics to the local Grafana instance, but not logs, which are only put into stdout. In the `explore` section, change the "Query type" to "Search" and there will be a list of all traces exported by Remediation Orchestrator. The trace with the longest duration will likely be the trace that covers the entirety of the script execution, and may be a helpful reference to see what is executed when a Remediation Orchestrator script is run.

![Grafana Trace](media/grafana_trace.png)

## Understanding Entrypoints

All workflows have a beginning. In Remediation Orchestrator, this is referred to as an "entrypoint". Entrypoints are the start of all workflows and are declared using top-level only `register_*` apis.

```py
# register_workflow configures an api endpoint at POST /script/{scriptName}/{myFunction}
# that translates JSON args to function args automatically based on the docstring for myFunction
# and uses the following optional arguments
#    workflow_id= an optional function to define the id of the spawned workflow (used for deduplication)
#    query= an optional function that supplies additional info when users run GET /script/{scriptName}/{myFunction}/:workflowID to provide status updates prior to the workflow function returning
# all data returned by myFunction is available at the end of the workflow.
register_workflow(myFunction, workflow_id=myIDFunc, query=myQueryFunc)

# register_cron configures a function to run every so often using temporal's built in schedule feature
register_cron("5m", myFunction)
```

Workflows run from the start of an entrypoint to the end.


### Circuit Breaker

Workflows can be configured to use a circuit breaker. This is a mechanism that prevents a workflow from being executed if it has been executed too many times in a given time period. This is useful for preventing too many nodes from entering break/fix at the same time.

```py
register_workflow(myFunction, circuit_breaker=circuitBreakerConfig)
```

The circuit breaker config is a map with the following keys:

* `threshold`: The number of times a workflow can be executed in a given time period.
* `interval`: The time period in which the threshold is applied. This is a `time.Duration` string, e.g. `"1h"`, `"10m"`, `"1s"`.
* `auto_reset`: Whether the circuit breaker should automatically reset after the time period has passed. Default is `true`.

If `auto_reset` is true, if the circuit breaker is tripped, it will automatically reset back closed after the time period has passed. If `auto_reset` is false, the circuit breaker will remain in the open state even after the time period has passed. To reset the circuit breaker manually, you'll find a "reset" button on the Remediation Orchestrator UI workflows page (`/workflows`).
