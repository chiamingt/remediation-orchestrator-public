# Use the NRO Helm stack from Bazel

The `helm/` directory is the Bazel module `nro_helm`. Use this page to add it to your own
Bazel module and to look up its targets and pinned tools. To build, copy, sign, or verify
artifacts step by step, follow [Build and consume artifacts](docs/operations/artifacts.md).

Find the section or page for your task:

| You want to | Use |
| --- | --- |
| Depend on `nro_helm` from your module | [Add the module](#add-the-module) |
| Look up a target | [Artifact targets](#artifact-targets) |
| Build artifacts with your own attributes | [Bazel artifact rules](docs/reference/bazel-rules.md) |
| Read a bundle layout or provenance statement | [Bundle and provenance formats](docs/reference/bundle-format.md) |
| Use the pinned tools | [Pinned tools](#pinned-tools) |
| Check network use or build behind a download mirror | [Bazel network use](docs/reference/bazel-network.md) |
| Run the stack's tests | [Validating the Helm deployment](VALIDATION.md) |

These interfaces need Bazel 9.0.0 or later. The tested version is in `.bazelversion`
([support matrix](docs/reference/tools.md#support-matrix)). Use that version, for example
through [Bazelisk](https://github.com/bazelbuild/bazelisk). You do not need Bazel to
deploy the stack, because operator commands use
[native Helmfile](docs/reference/tools.md#prerequisites).

From the `helm/` directory, the labels start with `//`. From a module that depends on
`nro_helm`, write `@nro_helm//` instead, for example `bazel test @nro_helm//:tests`.

## Add the module

`nro_helm` is in no registry yet, so pin it with a `bazel_dep` and one
[override](https://bazel.build/external/module#overrides) in your `MODULE.bazel`.
[Bzlmod](https://bazel.build/external/overview) is Bazel's module system. The module
lives in the `helm/` directory of the public repository. For CI, pin a pushed commit:

```starlark
bazel_dep(name = "nro_helm", version = "0.1.0")

git_override(
    module_name = "nro_helm",
    remote = "https://github.com/dsx-ai-factory/remediation-orchestrator.git",
    strip_prefix = "helm",
    commit = "<full commit SHA>",
)
```

Choose the override that fits your setup:

| Override | When | Shape |
| --- | --- | --- |
| `git_override` | CI and shared branches | `remote`, a full `commit`, and `strip_prefix = "helm"`, as above |
| `local_path_override` | Working on both repositories at the same time | `path = "../remediation-orchestrator/helm"` |
| `archive_override` | A mirror that serves a byte-stable archive | `urls`, `integrity = "sha256-<base64>"`, and `strip_prefix` |

CI cannot fetch a local path. For an archive of the whole repository, include `/helm` in
the `archive_override` `strip_prefix`.

Then check the setup by running the module's tests from your module:

```sh
# Run the module's tests from your module.
bazel test @nro_helm//:tests
```

Adding `nro_helm` has these effects on your module:

| Item | Effect |
| --- | --- |
| Dependencies | rules_multitool 1.11.1 and rules_python 2.0.1 from the Bazel Central Registry, as minimum versions |
| Tool pins | A rules_multitool hub of their own, `nro_helm_tools`; your `@multitool` hub and its pins are unaffected |
| Python | The module requests a Python 3.12 toolchain; your default Python is unchanged. The module's Python launchers and actions start through a `python3` on `PATH`. Its build actions and tests then run on the 3.12 toolchain. The signing and publishing launchers run on the Python version your build selects |
| Settings | Only your own `.bazelrc`, registries, and downloader configuration apply; `nro_helm`'s do not |

Bazel raises lower consumer versions of the two dependencies to these minimums.
`--check_direct_dependencies` warns until you raise your own `bazel_dep`.

Reference the tools as `@nro_helm//tools:<tool>`, never through the `nro_helm_tools` hub.

If your module also uses the `multitool` extension from
`@rules_multitool//multitool:extension.bzl`, rules_multitool 1.11.1 reports
`nro_helm_tools` as your direct dependency. Unless you already import it, Bazel then
warns that it is not imported, and `bazel mod tidy` adds it to that extension's
`use_repo`. Both the warning and the import are harmless. Modules that do not use the
extension get no warning and need no import.

The [consumer module example](examples/consumer-module/README.md) is a complete module
of its own that depends on `nro_helm` and builds artifacts with its public rules.

## Artifact targets

`bazel build` writes local files only. It does not load images, push artifacts or sign
them. To sign, run a signing target with `bazel run`. To push, run a publish target, and
add `--sign` to sign first. The table lists each public target and its outputs:

| Label | Default outputs | Output groups | Providers |
| --- | --- | --- | --- |
| `//charts:remediation_orchestrator_package` | `remediation_orchestrator_package.tgz` | `metadata` | `NroChartInfo` |
| `//charts:remediation_orchestrator_bootstrap_package` | `remediation_orchestrator_bootstrap_package.tgz` | `metadata` | `NroChartInfo` |
| `//charts:remediation_orchestrator_oci` | `remediation_orchestrator_oci/`, `remediation_orchestrator_oci.digest` | `layout`, `digest` | `NroOciInfo`, `NroChartInfo` |
| `//charts:remediation_orchestrator_bootstrap_oci` | `remediation_orchestrator_bootstrap_oci/`, `remediation_orchestrator_bootstrap_oci.digest` | `layout`, `digest` | `NroOciInfo`, `NroChartInfo` |
| `//charts:remediation_orchestrator_relay_agent_package` | `remediation_orchestrator_relay_agent_package.tgz` | `metadata` | `NroChartInfo` |
| `//charts:remediation_orchestrator_relay_agent_oci` | `remediation_orchestrator_relay_agent_oci/`, `remediation_orchestrator_relay_agent_oci.digest` | `layout`, `digest` | `NroOciInfo`, `NroChartInfo` |
| `//:chart_packages` | All three `.tgz` packages | None | None |
| `//:charts_bundle` | `charts_bundle/`, `charts_bundle.digest`, `charts_bundle.provenance.json` | `layout`, `digest`, `provenance` | `NroOciInfo`, `NroProvenanceInfo` |
| `//:charts_bundle_attest` | The signing launcher | None | None |
| `//:charts_bundle_publish` | The publish launcher | None | None |

These packages keep each source `Chart.yaml` version and have no `appVersion`. Their
`metadata` output group holds `<name>.chart.json`, the packaged `Chart.yaml` as JSON. To
find the files from the Helm module root, run `bazel info bazel-bin`
([Locate the outputs](docs/operations/artifacts-build.md#locate-the-outputs)). From another
module, print the output paths with
`bazel cquery --output=files @nro_helm//:charts_bundle`.

The chart sources, `//charts:remediation_orchestrator`,
`//charts:remediation_orchestrator_bootstrap` and
`//charts:remediation_orchestrator_relay_agent`, are public filegroups of every file in each
chart directory except Python bytecode and `*.local.yaml` files. Their packageable subsets,
`//charts:remediation_orchestrator_package_srcs` and
`//charts:remediation_orchestrator_bootstrap_package_srcs` and
`//charts:remediation_orchestrator_relay_agent_package_srcs`, hold only the files a package
may contain. Use those as `srcs` of
[nro_helm_package](docs/reference/bazel-rules.md#nro_helm_package) to package a chart with
your own attributes.

### Application root targets

The application source root depends on `nro_helm` through a `local_path_override` to
`helm/`. It adds these targets, which you run from that root:

| Label | Purpose |
| --- | --- |
| `//:charts_with_image_bundle` | The image bundle: both NRO charts with `image.digest` preset to the bundled image |
| `//:flat_registry_bundle` | Private publication bundle with the same image pins and source chart names |
| `//:charts_with_image_bundle_attest` | The signing target; `bazel run` signs the bundle's provenance |
| `//:charts_with_image_bundle_publish` | The publish target; `bazel run` pushes the image and both charts, optionally signing first |
| `//:relay_agent_chart_with_image_bundle` | The relay chart pinned to the bundled `//cmd/agent:agent.image.index`, separate from the server image |

The bundle uses
[nro_charts_with_image_bundle](docs/reference/bazel-rules.md#nro_charts_with_image_bundle) with
`image = "//cmd/maestro:maestro.image.index"` for Linux amd64 and arm64, and
`image_acquisition = "local-build-target"`. The macro's reference lists its generated
chart targets.

The bundle has the same outputs and output groups as `//:charts_bundle`, with
`charts_with_image_bundle` in place of `charts_bundle` in each file name. For digest
versions and official releases, refer to
[Build the image bundle](docs/operations/artifacts-build.md#optional-build-the-bundle-with-the-nro-image).
The bundle and chart targets are tagged `manual` and `no-remote-cache`, and the launchers
are tagged `manual`. Images use this root's
[toolchains](../docs/docs/deployment/images.md#toolchain-and-architecture).

Only root-module overrides apply. A module that depends on the application module,
`nv_maestro` (its `MODULE.bazel` name), must also provide its own `nro_helm` override,
because `nro_helm` is not in a registry.

## Pinned tools

`bazel/tools.lock.json` pins each tool for Linux and macOS on x86_64 and arm64:

| Tool | Label |
| --- | --- |
| Helm | `//tools:helm` |
| Helmfile | `//tools:helmfile` |
| yq (mikefarah) | `//tools:yq` |
| jq | `//tools:jq` |
| kubectl | `//tools:kubectl` |
| oras | `//tools:oras` |
| Cosign | `//tools:cosign` |

The [support matrix](docs/reference/tools.md#support-matrix) lists the Helm,
Helmfile, jq, and yq versions, and each download URL in the lock names the pinned version
of every tool. The labels work with `bazel run`, in `data`, and with
[`$(rlocationpath ...)`](https://bazel.build/reference/be/make-variables#predefined_label_variables),
which gives a runfiles path a test can resolve at run time. The list of tools is
`TOOLS` in `bazel/private/common.bzl`, which `//tools` reads.

The lock also pins Helm 3.19.4 as `helm3`. The `*_helm3_test` chart suites and
`//bazel/tests:publish_test` use it, and `//tools`
does not expose it. These test pins do not set the native deployment minimum. Native
Helmfile supports Helm 3.19.4 or later, including Helm 4
([prerequisites](docs/reference/tools.md#prerequisites)).

The bootstrap chart's
[image contract](charts/remediation-orchestrator-bootstrap/README.md#images) lists what
its Jobs need from each image. To upgrade a tool, follow the
[upgrade steps](VALIDATION.md#upgrade-a-pinned-tool).

## Next steps

- Start from a working module: the
  [consumer module example](examples/consumer-module/README.md).
- Build artifacts with your own attributes:
  [Bazel artifact rules](docs/reference/bazel-rules.md).
- Build, copy, sign or verify artifacts step by step:
  [Build and consume artifacts](docs/operations/artifacts.md).
- Run the module's tests and choose faster subsets: [Validation](VALIDATION.md).
