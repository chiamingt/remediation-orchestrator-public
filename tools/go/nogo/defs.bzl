# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""nogo for Remediation Orchestrator, shared with builds that depend on this module."""

load("@bazel_skylib//rules:write_file.bzl", "write_file")
load("//third_party/nogo-analyzer/staticcheck:def.bzl", "ANALYZERS", "staticcheck_analyzers")

# Discovered by
# bazel query @org_golang_x_tools//go/analysis/passes/... | grep go_default | grep -v test
_X_TOOLS_ANALYZERS = [
    "@org_golang_x_tools//go/analysis/passes/appends:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/asmdecl:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/assign:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/atomic:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/atomicalign:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/bools:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/buildssa:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/buildtag:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/composite:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/copylock:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/ctrlflow:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/deepequalerrors:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/defers:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/directive:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/errorsas:go_default_library",
    # NOTE(G3): Not sure what this one is ;)
    # "@org_golang_x_tools//go/analysis/passes/fieldalignment:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/findcall:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/framepointer:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/httpmux:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/httpresponse:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/ifaceassert:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/inspect:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/loopclosure:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/lostcancel:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/nilfunc:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/nilness:go_default_library",
    # NOTE(G3): This analyzer is causing some cgo issues, it seems like preprocessor issues macros
    # are being reported as errors from temporal's sql library... for now lets disable this specific analyzer.
    # "@org_golang_x_tools//go/analysis/passes/pkgfact:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/printf:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/reflectvaluecompare:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/shadow:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/shift:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/sigchanyzer:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/slog:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/sortslice:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/stdmethods:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/stringintconv:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/structtag:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/timeformat:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/unmarshal:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/unreachable:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/unsafeptr:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/unusedresult:go_default_library",
    # NOTE(G3): Think about reenabling this... was causing issues
    # "@org_golang_x_tools//go/analysis/passes/unusedwrite:go_default_library",
    "@org_golang_x_tools//go/analysis/passes/usesgenerics:go_default_library",
]

# The labels resolve in this module, so a build that depends on it uses the
# list as it is.
NOGO_ANALYZERS = [str(Label(analyzer)) for analyzer in _X_TOOLS_ANALYZERS + [
    "//sdk/temporalutil/analysis/passes/getversiondupes",
    "//sdk/temporalutil/analysis/passes/workflowchecker",
    "//sdk/analysis/passes/testenvcounter",
    "//tools/go/ruleguard",
    "//sdk/analysis/passes/constructorcheck",
    "//sdk/analysis/passes/workflowstartcheck",
] + staticcheck_analyzers(
    ANALYZERS + [
        "-ST1000",  # FIXME: at least one file in a package should have a package comment
        "-ST1003",  # FIXME: should not use ALL_CAPS in Go names; use CamelCase instead
        "-ST1005",  # FIXME: huge errors in src/wfrun/ because of this
        "-ST1020",  # FIXME: comment on exported type Foo should be of the form "Foo ..."
    ],
    "//third_party/nogo-analyzer/staticcheck",
)]

def nogo_config(name, out, prefix = "", default = {}, override = {}):
    """Writes the nogo config for this module's files and a dependent build's own.

    prefix is where this module's files sit in the build: "" in its own build,
    "external/nv_maestro\\+/" in a build that depends on it. default and
    override add the dependent build's file patterns: default goes to every
    analyzer, override adds per-analyzer patterns on top of it. For more
    information, check rules_go's nogo documentation.
    """
    module_default = {
        "exclude_files": {
            # Other external dependencies are outside the go_sdk.nogo includes in MODULE.bazel.
            prefix + "third_party/": "third_party",

            # We want to avoid using mock generator, these listed below are exceptions and eventually we should migrate
            # them to simulator/test container.
            # Any future addition continue to be based on exception.
            prefix + "modules/oci/mock_compute_client_test.go": "mock generated using vektra/mockery",
            prefix + "modules/objectstore/mockS3Client_test.go": "mock generated using mockery",
            prefix + "modules/objectstore/mockObjectStoreProvider_test.go": "mock generated using mockery",

            # NOTE(G3): Some issues with nogo cgo things
            # https://github.com/bazelbuild/rules_go/issues/3619
            # https://github.com/bazelbuild/rules_go/issues/2513
            "cgo[\\\\,\\/]github.com[\\\\,\\/]shirou[\\\\,\\/]gopsutil[\\\\,\\/]": "third_party cgo",
        },
    }
    module_override = {
        "constructorcheck": {
            "exclude_files": {
                prefix + "modules/.*_test\\.go$": "module tests",
            },
            "only_files": {
                prefix + "modules/": "module constructors",
            },
        },
        # Per-file grandfathered ruleguard exceptions are encoded as Where-clause
        # exclusions in tools/go/ruleguard/gorules/rules.go instead, so each rule
        # suppresses only the specific patterns it needs to allow.
    }

    # nogo replaces _base's exclude_files with an analyzer's own instead of
    # adding to them, so every analyzer carries the shared patterns itself.
    shared = _merge(module_default, default)
    config = {}
    for analyzer in ["_base", "SA1019", "constructorcheck", "ruleguard", "workflowstartcheck"]:
        config[analyzer] = _merge(_merge(shared, module_override.get(analyzer, {})), override.get(analyzer, {}))
    write_file(
        name = name,
        out = out,
        content = [json.encode_indent(config)],
    )

def _merge(settings, extra):
    merged = dict(settings)
    for key, files in extra.items():
        merged[key] = settings.get(key, {}) | files
    return merged
