# LaunchLayer

The LaunchLayer module inspects compute instances and submits and tracks lifecycle operations through the LaunchLayer Compute API. It uses Starfleet service account OAuth credentials from the worker deployment.

## Prerequisites

- A reachable HTTPS LaunchLayer Compute API gateway with the required lifecycle actions enabled.
- An SSA client approved for the LaunchLayer organization and actions. Use the scope assigned to that client.
- The NRO execution tenant UUID and an SSA client secret supplied to each worker that runs its activities.

## Configuration

Enable the module in tenant TOML:

```toml
[modules.launchlayer]
```

Set individual environment variables on each worker using the prefix
`MAESTRO_LAUNCHLAYER_<TENANT_UUID>_`. Uppercase the NRO execution tenant UUID and
replace its hyphens with underscores. For example, the single-tenant default UUID
`00000000-0000-0000-0000-000000000001` uses the prefix
`MAESTRO_LAUNCHLAYER_00000000_0000_0000_0000_000000000001_`.

| Suffix | Value |
| --- | --- |
| `BASE_URL` | HTTPS Compute API gateway, including any path prefix before `/v1` |
| `ORG_ID` | LaunchLayer organization authorized for this client |
| `SSA_TOKEN_URL` | HTTPS SSA token endpoint |
| `CLIENT_ID` | SSA client ID |
| `SCOPE` | OAuth scope assigned to the SSA client |
| `CLIENT_SECRET` | Client secret injected from a secret manager or Kubernetes Secret |
| `CLIENT_SECRET_PATH` | Path to a mounted client-secret file, if using a file |

Set exactly one of `CLIENT_SECRET` and `CLIENT_SECRET_PATH`. A secret injected as
an environment variable changes on worker restart. A mounted secret file is
read whenever the worker mints a token. Restart workers after changing the
other settings.

For Kubernetes, use the worker chart's `extraEnv` or `extraEnvFrom` settings.
For example, inject the client secret with a Secret reference:

```yaml
- name: MAESTRO_LAUNCHLAYER_00000000_0000_0000_0000_000000000001_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: launchlayer-credentials
      key: client-secret
```

The worker uses the execution tenant UUID to select its settings and rejects a
call without a valid profile. Keep the environment and any mounted secret
files under deployment-operator control. The worker rejects redirects from both the token endpoint and the Compute
gateway.

## Workflow API

Use `resolve_instance` to look up the target if you have its hardware ID.
Pass the target's instance ID and a caller-supplied operation ID to the restart function. Use a new operation ID for each intended
restart. If submission is uncertain, retry with the same instance ID, operation
ID, action, and reason. LaunchLayer can return the previous result when you
reuse an operation ID for that instance with the same action and reason.

```python
def restart_instance(instance_id, operation_id):
    submitted = launchlayer.submit_operation(
        instance_id,
        operation_id,
        "RESTART",
        "Restart requested by operator",
    )
    state = launchlayer.get_operation(instance_id, submitted.operation_id)
    terminal = launchlayer.wait_for_operation(instance_id, submitted.operation_id)
    print(state.status, terminal.status, terminal.error_code, terminal.retryable)
```

`resolve_instance` also accepts `machine_id` instead of `serial`. It rejects ambiguous and terminating allocations.

`instance.instance_type` is the Settings catalog name. To distinguish bare metal from a VM, look up the catalog entry and check its machine type.

Supported actions are `RESTART` and `POWER_CYCLE`. Virtual machines support `RESTART`. `POWER_CYCLE` requires a reason and a compatible bare-metal provider.

`wait_for_operation` returns on `SUCCEEDED`, `FAILED`, or `NEEDS_ATTENTION`. `NEEDS_ATTENTION` means the outcome is unconfirmed and needs operator review. `POWER_CYCLE` success means the provider accepted the command. Check fresh instance health before proceeding with work that requires a recovered node. The health observation includes `provider_state` when LaunchLayer reports it. For example, a host can be `Ready` while its health state is `DEGRADED`. The provider's optional `retryable` hint appears as `None` when absent.
