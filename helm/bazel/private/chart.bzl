# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""nro_helm_package. Private; load it from //bazel:defs.bzl."""

load(":common.bzl", "IMAGE_ATTR", "image_layout", "repo_relative", "run_offline")
load(":flags.bzl", "NroStampInfo")

visibility("//...")

NroChartInfo = provider(
    doc = "A packaged Helm chart.",
    fields = {
        "archive": "File: the Helm package (.tgz) that helm package wrote.",
        "metadata": "File: the archive's Chart.yaml as a JSON object, with the effective name, version and appVersion.",
    },
)

def _stage_pair(file):
    return [repo_relative(file), file.path]

def _check_path(label, attribute, path):
    if not path or path.startswith("/") or path.endswith("/") or ".." in path.split("/") or "." in path.split("/") or "//" in path:
        fail("{}: {} must be a normalized relative path, got {}".format(label, attribute, repr(path)))

def _stamp(ctx):
    """Bazel's stamp convention: 1 always, 0 never, -1 follows --stamp."""
    if ctx.attr.stamp == -1:
        return ctx.attr._stamp[NroStampInfo].stamp
    return ctx.attr.stamp == 1

def _nro_helm_package_impl(ctx):
    root = ctx.attr.chart_root
    _check_path(ctx.label, "chart_root", root)
    files = ctx.files.srcs
    repositories = {file.owner.repo_name: None for file in files}
    if len(repositories) != 1:
        fail("{}: srcs must come from one repository, got {}".format(ctx.label, sorted(repositories)))
    for file in files:
        path = repo_relative(file)
        if path != root and not path.startswith(root + "/"):
            fail("{}: {} is outside chart_root {}".format(ctx.label, path, root))

    archive = ctx.actions.declare_file(ctx.label.name + ".tgz")
    metadata = ctx.actions.declare_file(ctx.label.name + ".chart.json")
    args = ctx.actions.args()
    args.add("--helm", ctx.executable._helm)
    args.add("--yq", ctx.executable._yq)
    args.add("--chart-root", root)
    if ctx.attr.chart_name:
        args.add("--chart-name", ctx.attr.chart_name)
    args.add("--archive", archive)
    args.add("--metadata", metadata)
    if ctx.attr.version:
        args.add("--version", ctx.attr.version)
    if ctx.attr.app_version:
        args.add(ctx.attr.app_version, format = "--app-version=%s")
    inputs = files
    if _stamp(ctx):
        # Unstamped packages do not read the status file, so they stay cached when it
        # changes.
        args.add("--stable-status", ctx.info_file)
        inputs = inputs + [ctx.info_file]
    if ctx.attr.image:
        layout = image_layout(ctx)
        args.add("--image-layout", layout.path)
        inputs = inputs + [layout]

    # Positional DEST SOURCE pairs; directories expand to their files.
    args.add("--")
    args.add_all(files, map_each = _stage_pair)
    run_offline(
        ctx,
        ctx.executable._packager,
        args,
        inputs,
        [archive, metadata],
        "NroHelmPackage",
        "Packaging Helm chart %{label}",
        tools = [ctx.attr._helm[DefaultInfo].files_to_run, ctx.attr._yq[DefaultInfo].files_to_run],
    )
    return [
        DefaultInfo(files = depset([archive])),
        OutputGroupInfo(metadata = depset([metadata])),
        NroChartInfo(archive = archive, metadata = metadata),
    ]

nro_helm_package = rule(
    implementation = _nro_helm_package_impl,
    doc = """Packages one Helm chart with the pinned Helm 4; with image, pins image.digest and derives the chart version and appVersion.

Outputs `<name>.tgz` and, in output group `metadata`, `<name>.chart.json`. The
nro_helm_package section of docs/reference/bazel-rules.md is the contract.""",
    attrs = {
        "srcs": attr.label_list(
            allow_files = True,
            mandatory = True,
            doc = "The chart's files, all under chart_root and from one repository, such as @nro_helm//charts:remediation_orchestrator_package_srcs.",
        ),
        "chart_name": attr.string(doc = "Optional packaged Chart.yaml name. Defaults to the source chart name."),
        "chart_root": attr.string(
            mandatory = True,
            doc = "Directory holding Chart.yaml, relative to the root of the repository that owns srcs, such as charts/remediation-orchestrator.",
        ),
        "version": attr.string(doc = "Packaged chart version (helm package --version); default: Chart.yaml's; with image, STABLE_NRO_VERSION from stable status when stamping, or else the digest version <Chart.yaml version>-<64 hex>."),
        "app_version": attr.string(doc = "Packaged appVersion (helm package --app-version); default: Chart.yaml's, or with image the packaged chart version with + written as _, the tag that nro_oci_publish pushes the image under by default."),
        "image": IMAGE_ATTR,
        "stamp": attr.int(
            default = -1,
            values = [-1, 0, 1],
            doc = "Whether the package reads stable status: STABLE_NRO_REVISION for the org.opencontainers.image.revision annotation, and for a chart pinned to image without version, STABLE_NRO_VERSION. 1 always, 0 never, -1 when the build sets --stamp. Does not control stamping of the image target.",
        ),
        "_stamp": attr.label(
            default = Label(":stamp"),
            providers = [NroStampInfo],
        ),
        "_packager": attr.label(
            default = Label(":chart"),
            executable = True,
            cfg = "exec",
        ),
        "_helm": attr.label(
            default = Label("@nro_helm_tools//tools/helm"),
            executable = True,
            cfg = "exec",
        ),
        "_yq": attr.label(
            default = Label("@nro_helm_tools//tools/yq"),
            executable = True,
            cfg = "exec",
        ),
    },
)
