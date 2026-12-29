# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Checks the chart packages, chart OCI layouts and OCI bundles that Bazel built.

Packages are compared with their source charts; the pinned Helm renders the image-pinned
ones. OCI layouts are checked blob by blob, and the pinned ORAS pulls each chart layout
by its tag. Each bundle's provenance statement must equal the expected statement exactly.
The bundle writer also runs directly on altered inputs. The pinned yq reads YAML. Nothing
is published and no network is used: ORAS works on OCI layouts only.
"""

import functools
import hashlib
import json
import os
import re
import shutil
import tarfile
from pathlib import Path

from bazel.tests.support import (
    RUNFILES,
    blob,
    blob_path,
    check,
    env_layout,
    expect_failure,
    fail,
    layout_inputs,
    location,
    statement_path,
    succeeds,
)
from bazel.tests.support import (
    run as run_process,
)

TMP = Path(os.environ["TEST_TMPDIR"])
INDEX = "application/vnd.oci.image.index.v1+json"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
HELM_CONFIG = "application/vnd.cncf.helm.config.v1+json"
HELM_CHART = "application/vnd.cncf.helm.chart.content.v1.tar+gzip"
BUNDLE_TYPE = "application/vnd.nvidia.nro.bundle.v1"
ROLE = "com.nvidia.nro.bundle.role"
TITLE = "org.opencontainers.image.title"
VERSION = "org.opencontainers.image.version"
STATEMENT_TYPE = "https://in-toto.io/Statement/v1"
SLSA_PROVENANCE = "https://slsa.dev/provenance/v1"
BUILD_TYPE = "urn:nvidia:nro:oci-bundle:v1"
BUILDER_ID = "urn:nvidia:nro:bazel:nro_oci_bundle"
APP_OCI_TARGET = "//charts:remediation_orchestrator_oci"
BOOTSTRAP_OCI_TARGET = "//charts:remediation_orchestrator_bootstrap_oci"
OVERRIDE_OCI_TARGET = "//bazel/tests:bootstrap_override_oci"
# Provenance names targets outside the main repository @@<canonical repo>//...; this
# module's prefix, empty when it is the main repository, comes from Bazel.
LABEL_PREFIX = os.environ.get("LABEL_PREFIX", "")
APP = "remediation-orchestrator"
BOOTSTRAP = "remediation-orchestrator-bootstrap"
RELAY = "remediation-orchestrator-relay-agent"


def env_path(var):
    return location(os.environ[var])


HELM = env_path("HELM")
ORAS = env_path("ORAS")
YQ = env_path("YQ")
HOME = TMP / "home"
TOOL_ENV = {
    "HOME": str(HOME),
    "HELM_CACHE_HOME": str(HOME / "cache"),
    "HELM_CONFIG_HOME": str(HOME / "config"),
    "HELM_DATA_HOME": str(HOME / "data"),
    "KUBECONFIG": str(HOME / "kubeconfig"),
    "PATH": os.environ.get("PATH", ""),
}


def run(*args, cwd=None):
    return succeeds(run_process(args, env=TOOL_ENV, cwd=cwd), " ".join(map(str, args)))


def yaml_json(text):
    source = TMP / "yaml-input.yaml"
    source.write_text(text)
    return json.loads(run(YQ, "--output-format=json", ".", source))


def walk(layout, descriptor, reached):
    """Collects every descriptor reachable from descriptor, checking each blob."""
    data = blob(layout, descriptor["digest"])
    check(len(data) == descriptor["size"], f"{layout}: {descriptor['digest']} has the wrong size")
    actual = "sha256:" + hashlib.sha256(data).hexdigest()
    check(actual == descriptor["digest"], f"{layout}: {descriptor['digest']} mismatch")
    reached.add(descriptor["digest"])
    if descriptor["mediaType"] == INDEX:
        children = json.loads(data)["manifests"]
    elif descriptor["mediaType"] == MANIFEST:
        document = json.loads(data)
        children = [document["config"], *document["layers"]]
    else:
        return reached
    for child in children:
        walk(layout, child, reached)
    return reached


def check_layout(layout, digest):
    """The layout is complete and closed; returns its root descriptor."""
    check(json.loads((layout / "oci-layout").read_bytes()) == {"imageLayoutVersion": "1.0.0"}, "oci-layout")
    listed = json.loads((layout / "index.json").read_bytes())["manifests"]
    check(listed[0]["digest"] == digest, f"{layout}: index.json must name the digest file's root first")
    reached = set()
    for descriptor in listed:
        walk(layout, descriptor, reached)
    stored = {"sha256:" + p.name for p in (layout / "blobs" / "sha256").iterdir()}
    check(stored == reached, f"{layout}: unreachable {stored - reached} or missing {reached - stored} blobs")
    for path in (layout / "blobs" / "sha256").iterdir():
        check(path.is_file() and not path.is_symlink(), f"{path} is not a regular file")
    return listed[0]


def source_chart(var):
    """A copy of a source chart from the runfiles, links resolved."""
    source = env_path(var).parent
    copy = TMP / "sources" / source.name
    if not copy.exists():
        shutil.copytree(source, copy, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    return copy


@functools.cache
def source_yaml(path):
    return yaml_json(path.read_text())


def pinned_version(version, digest):
    """The digest version: version with the <64 hex> pre-release identifier, before any build metadata."""
    release, plus, build = version.partition("+")
    separator = "." if "-" in release else "-"
    return f"{release}{separator}{digest.removeprefix('sha256:')}{plus}{build}"


def check_package(prefix, name, source, ignored, overrides=None, image=None):
    """image is the root digest the package is pinned to."""
    archive = env_path(prefix)
    metadata_bytes = env_path(prefix + "_METADATA").read_bytes()
    metadata = json.loads(metadata_bytes)
    with tarfile.open(archive, "r:gz") as tar:
        packaged = {}
        for member in tar.getmembers():
            check(member.isfile(), f"{archive}: {member.name} is not a regular file")
            check(member.name.startswith(name + "/"), f"{archive}: {member.name} is outside {name}/")
            packaged[member.name[len(name) + 1 :]] = tar.extractfile(member).read()
    expected = {
        p.relative_to(source).as_posix()
        for p in source.rglob("*")
        if p.is_file()
        and p.relative_to(source).parts[0] not in ignored
        and p.name != ".DS_Store"
        and not p.name.endswith(".tgz")
    }
    check(set(packaged) == expected, f"{archive}: holds {sorted(set(packaged) ^ expected)} against .helmignore")
    # Helm writes Chart.yaml from the chart's metadata; every other file is a copy,
    # except values.yaml in a package pinned to an image.
    for path, data in packaged.items():
        if path != "Chart.yaml" and not (image and path == "values.yaml"):
            check(data == (source / path).read_bytes(), f"{archive}: {path} differs from the source")
    if image:
        values = source_yaml(source / "values.yaml")
        want_values = values | {"image": values["image"] | {"digest": image, "tag": ""}}
        got_values = yaml_json(packaged["values.yaml"].decode())
        check(got_values == want_values, f"{prefix}: values.yaml is not the source pinned to {image}")

    source_meta = source_yaml(source / "Chart.yaml")
    want = source_meta | (overrides or {})
    if image and "version" not in (overrides or {}):
        want["version"] = pinned_version(source_meta["version"], image)
    # A package pinned to an image takes its version's tag form as appVersion, the
    # publisher's default image tag, unless the target sets one.
    if image and "appVersion" not in (overrides or {}):
        want["appVersion"] = want["version"].replace("+", "_")
    for key in ("name", "version", "appVersion", "description"):
        got, wanted = metadata.get(key), want.get(key)
        check(got == wanted, f"{prefix}: metadata {key} is {got!r}, not {wanted!r}")
    check(yaml_json(packaged["Chart.yaml"].decode()) == metadata, f"{prefix}: metadata is not the packaged Chart.yaml")
    return archive, metadata_bytes, packaged


def check_pinned_render(archive, metadata_bytes, source, image):
    """Helm 4 renders the preset digest once the CI values clear their tag, and valid chart labels."""
    args = ["--namespace", "packaged", "-f", source / "ci/lint-values.yaml", "--set", "image.tag="]
    rendered = run(HELM, "template", "release", archive, *args)
    rendered_image = re.compile(rf'^\s*image: "?{re.escape(image)}"?$', re.MULTILINE)
    check(rendered_image.search(rendered) is not None, f"{archive} does not render image {image}")
    rendered_yaml = TMP / (archive.stem + ".rendered.yaml")
    rendered_yaml.write_text(rendered)
    label_values = json.loads(
        run(YQ, "eval-all", "-o=json", '[.. | select(tag == "!!map") | .labels // {} | .[]]', rendered_yaml)
    )
    check(label_values, f"{archive} renders no labels")
    for label in label_values:
        check(isinstance(label, str) and len(label) <= 63, f"{archive}: invalid label value {label!r}")
    # The chart templates' truncation of <name>-<version> to a Kubernetes label value.
    metadata = json.loads(metadata_bytes)
    want = f"{metadata['name']}-{metadata['version']}".replace("+", "_")[:63].strip("-._")
    labels = re.findall(r'^\s*helm\.sh/chart: "?([^"\n]*)"?$', rendered, re.MULTILINE)
    check(labels, f"{archive} renders no helm.sh/chart label")
    for label in labels:
        valid = re.fullmatch(r"(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?", label) is not None
        check(len(label) <= 63 and valid, f"{archive}: helm.sh/chart {label} is not a label value")
        check(label == want, f"{archive}: helm.sh/chart is {label}, not {want}")


def check_chart_oci(var, archive, metadata_bytes, tag):
    layout, digest = env_layout(var)
    root = check_layout(layout, digest)
    check(root["mediaType"] == MANIFEST and root.get("artifactType") == HELM_CONFIG, f"{var}: root {root}")
    check(root.get("annotations", {}).get("org.opencontainers.image.ref.name") == tag, f"{var}: tag {root}")
    manifest = json.loads(blob(layout, digest))
    check(manifest["config"]["mediaType"] == HELM_CONFIG, f"{var}: config media type")
    check(blob(layout, manifest["config"]["digest"]) == metadata_bytes, f"{var}: config is not the chart metadata")
    check([layer["mediaType"] for layer in manifest["layers"]] == [HELM_CHART], f"{var}: layers")
    pulled = TMP / "oras-pull" / var
    run(ORAS, "pull", "--oci-layout", f"{layout}:{tag}", "-o", pulled)
    metadata = json.loads(metadata_bytes)
    filename = f"{metadata['name']}-{metadata['version']}.tgz"
    check(
        {p.name: p.read_bytes() for p in pulled.iterdir()} == {filename: archive.read_bytes()},
        f"{var}: oras pull did not write exactly {filename} with the package bytes",
    )
    return digest


def check_bundle(var, charts, image=None):
    """charts maps chart name to its chart OCI digest; image is (layout, root digest)."""
    layout, digest = env_layout(var)
    root = check_layout(layout, digest)
    check(root["mediaType"] == INDEX and root.get("artifactType") == BUNDLE_TYPE, f"{var}: root {root}")
    index = json.loads(blob(layout, digest))
    check(index.get("artifactType") == BUNDLE_TYPE, f"{var}: bundle artifactType")
    children = index["manifests"]
    listed = json.loads((layout / "index.json").read_bytes())["manifests"]
    check([d["digest"] for d in listed[1:]] == [c["digest"] for c in children], f"{var}: index.json children")
    chart_children = [c for c in children if c["annotations"][ROLE] == "chart"]
    image_children = [c for c in children if c["annotations"][ROLE] == "image"]
    check(len(chart_children) + len(image_children) == len(children), f"{var}: unknown roles")
    check(
        {c["annotations"][TITLE]: c["digest"] for c in chart_children} == charts,
        f"{var}: chart children do not keep their chart OCI digests",
    )
    for child in chart_children:
        check(child["mediaType"] == MANIFEST and child.get("artifactType") == HELM_CONFIG, f"{var}: {child}")
        check("platform" not in child, f"{var}: chart child has a platform")
        manifest = json.loads(blob(layout, child["digest"]))
        metadata = json.loads(blob(layout, manifest["config"]["digest"]))
        version = child["annotations"].get(VERSION)
        check(
            version == metadata["version"],
            f"{var}: {metadata['name']} version annotation is {version!r}, expected {metadata['version']!r}",
        )
    if image:
        image_layout, image_digest = image
        source_root = json.loads((image_layout / "index.json").read_bytes())["manifests"][0]
        check(len(image_children) == 1 and image_children[0]["digest"] == image_digest, f"{var}: image digest changed")
        check(image_children[0]["mediaType"] == source_root["mediaType"], f"{var}: image media type changed")
    else:
        check(not image_children, f"{var}: unexpected image child")


def sha256(digest):
    algorithm, hex_digest = digest.split(":", 1)
    check(algorithm == "sha256", f"{digest} is not sha256")
    return {"sha256": hex_digest}


def check_provenance(var, subject, charts, image=None):
    """charts lists (target, chart OCI digest); image is (target, acquisition, layout, root digest).

    Targets are //pkg:name in this module; LABEL_PREFIX names its repository. The statement
    must equal the expected one exactly.
    """
    subject = LABEL_PREFIX + subject
    charts = [(LABEL_PREFIX + target, chart_digest) for target, chart_digest in charts]
    if image:
        image = (LABEL_PREFIX + image[0], *image[1:])
    layout, digest = env_layout(var)
    statement_file = statement_path(var)
    data = statement_file.read_bytes()
    statement = json.loads(data)
    canonical = json.dumps(statement, ensure_ascii=False, separators=(",", ":")).encode()
    check(data == canonical, f"{var}: the provenance is not compact JSON")
    children = json.loads(blob(layout, digest))["manifests"]
    dependencies = [
        {"name": target, "digest": sha256(chart_digest), "mediaType": MANIFEST, "annotations": child["annotations"]}
        for (target, chart_digest), child in zip(charts, children)
    ]
    for child in children[: len(charts)]:
        check(child["annotations"][ROLE] == "chart" and set(child["annotations"]) == {ROLE, TITLE, VERSION}, var)
    external = {"bundle": subject, "charts": [target for target, _ in charts]}
    if image:
        target, acquisition, image_layout, image_digest = image
        source_root = json.loads((image_layout / "index.json").read_bytes())["manifests"][0]
        dependencies.append(
            {
                "name": target,
                "digest": sha256(image_digest),
                "mediaType": source_root["mediaType"],
                "annotations": {ROLE: "image"},
            }
        )
        external["image"] = {"target": target, "acquisition": acquisition}
    check(len(children) == len(dependencies), f"{var}: the bundle has {len(children)} children")
    expected = {
        "_type": STATEMENT_TYPE,
        "subject": [{"name": subject, "digest": sha256(digest)}],
        "predicateType": SLSA_PROVENANCE,
        "predicate": {
            "buildDefinition": {
                "buildType": BUILD_TYPE,
                "externalParameters": external,
                "resolvedDependencies": dependencies,
            },
            "runDetails": {"builder": {"id": BUILDER_ID}},
        },
    }
    check(
        statement == expected,
        f"{var}: provenance\n{json.dumps(statement, indent=2)}\nis not\n{json.dumps(expected, indent=2)}",
    )


# Provenance parameters for the bundle writer's input-rejection cases.
WRITER_PARAMETERS = {
    "subject": "//test:bundle",
    "charts": ["//test:chart"],
    "image": {"name": "//test:image", "acquisition": "local-build-target"},
}


def expect_rejected(name, diagnostic, *args):
    """Runs the bundle writer on altered inputs; it must fail with diagnostic."""
    out = TMP / "writer" / name
    parameters = TMP / "writer-parameters.json"
    parameters.write_text(json.dumps(WRITER_PARAMETERS))
    provenance = ["--provenance-parameters", parameters, "--provenance", f"{out}.provenance.json"]
    command = [env_path("OCI_WRITER"), "bundle", "--layout", out, "--digest", f"{out}.digest", *args, *provenance]
    result = run_process(command, env=dict(os.environ) | RUNFILES.EnvVars())
    expect_failure(result, name, diagnostic)


def mutable_copy(source, name):
    copy = TMP / "inputs" / name
    # Corruption cases need writable copies, not Bazel's read-only output modes.
    shutil.copytree(source, copy, copy_function=shutil.copyfile)
    return copy


def image_blob(layout, media_type):
    """The path of the first blob of media_type reachable from the layout root."""
    root = json.loads((layout / "index.json").read_bytes())["manifests"][0]
    pending = [root]
    while pending:
        descriptor = pending.pop()
        if descriptor["mediaType"] == media_type:
            return blob_path(layout, descriptor["digest"])
        data = json.loads(blob(layout, descriptor["digest"])) if descriptor["mediaType"] in (INDEX, MANIFEST) else {}
        pending += data.get("manifests", []) + ([data["config"]] if "config" in data else []) + data.get("layers", [])
    fail(f"{layout} has no {media_type}")


def check_writer(chart, other_chart, image_index):
    layer = "application/vnd.oci.image.layer.v1.tar+gzip"
    missing = mutable_copy(image_index, "missing")
    missing_blob = image_blob(missing, layer)
    missing_blob.unlink()
    expect_rejected("missing", str(missing_blob), "--chart", *chart, "--image", missing)

    resized = mutable_copy(image_index, "resized")
    with open(image_blob(resized, layer), "ab") as stream:
        stream.write(b"\0")
    expect_rejected("resized", "its descriptor says", "--chart", *chart, "--image", resized)

    corrupted = mutable_copy(image_index, "corrupted")
    path = image_blob(corrupted, layer)
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF
    path.write_bytes(bytes(data))
    expect_rejected("corrupted", "does not match its digest", "--chart", *chart, "--image", corrupted)

    two_roots = mutable_copy(image_index, "two-roots")
    index = json.loads((two_roots / "index.json").read_bytes())
    index["manifests"] *= 2
    (two_roots / "index.json").write_text(json.dumps(index))
    expect_rejected("two-roots", "must name exactly one manifest", "--chart", *chart, "--image", two_roots)

    expect_rejected("chart-image", "is not a container image", "--chart", *chart, "--image", chart[0])
    expect_rejected("mismatched", "does not name the manifest", "--chart", chart[0], other_chart[1])
    expect_rejected("duplicate", "appears twice", "--chart", *chart, "--chart", *chart)


def image_root(var):
    layout = env_path(var)
    return layout, json.loads((layout / "index.json").read_bytes())["manifests"][0]["digest"]


def check_pinned(app_source, bootstrap_source):
    """The packages pinned to an image, their OCI layouts and the bundle that carries the image."""
    index_image = image_root("IMAGE_INDEX")
    digest = index_image[1]
    app, app_meta, _ = check_package("APP_PINNED", APP, app_source, {"ci"}, image=digest)
    bootstrap, bootstrap_meta, _ = check_package(
        "BOOTSTRAP_PINNED",
        BOOTSTRAP,
        bootstrap_source,
        {"ci", "tests"},
        image=digest,
    )
    check_pinned_render(app, app_meta, app_source, f"{APP}@{digest}")
    check_pinned_render(bootstrap, bootstrap_meta, bootstrap_source, f"registry.example.invalid/{APP}@{digest}")

    # Digest versions have no build metadata here: they are the tags.
    app_digest = check_chart_oci("APP_PINNED_OCI", app, app_meta, json.loads(app_meta)["version"])
    bootstrap_version = json.loads(bootstrap_meta)["version"]
    bootstrap_digest = check_chart_oci("BOOTSTRAP_PINNED_OCI", bootstrap, bootstrap_meta, bootstrap_version)
    check_bundle("BUNDLE_PINNED", {APP: app_digest, BOOTSTRAP: bootstrap_digest}, index_image)
    flat, flat_meta, _ = check_package("APP_FLAT", APP, app_source, {"ci"}, image=digest)
    check_pinned_render(flat, flat_meta, app_source, f"{APP}@{digest}")
    flat_digest = check_chart_oci("APP_FLAT_OCI", flat, flat_meta, json.loads(flat_meta)["version"])
    check_bundle("BUNDLE_FLAT", {APP: flat_digest, BOOTSTRAP: bootstrap_digest}, index_image)
    check_provenance(
        "BUNDLE_FLAT",
        "//bazel/tests:bundle_flat",
        [
            ("//bazel/tests:bundle_flat_remediation_orchestrator_oci", flat_digest),
            ("//bazel/tests:bundle_flat_remediation_orchestrator_bootstrap_oci", bootstrap_digest),
        ],
        ("//bazel/tests:image_index", "supplied", *index_image),
    )

    prefix = "//bazel/tests:bundle_pinned_"
    check_provenance(
        "BUNDLE_PINNED",
        "//bazel/tests:bundle_pinned",
        [
            (prefix + "remediation_orchestrator_oci", app_digest),
            (prefix + "remediation_orchestrator_bootstrap_oci", bootstrap_digest),
        ],
        ("//bazel/tests:image_index", "supplied", *index_image),
    )


def check_relay_flat(source, original):
    index_image = image_root("IMAGE_INDEX")
    flat_name = "maestro-relay-agent"
    flat, metadata, _ = check_package("RELAY_FLAT", flat_name, source, {"ci"}, {"name": flat_name}, index_image[1])
    check_pinned_render(flat, metadata, source, f"agent@{index_image[1]}")
    chart_digest = check_chart_oci("RELAY_FLAT_OCI", flat, metadata, json.loads(metadata)["version"])
    check_bundle("RELAY_FLAT_BUNDLE", {flat_name: chart_digest}, index_image)
    check_provenance(
        "RELAY_FLAT_BUNDLE",
        "//bazel/tests:relay_flat_bundle",
        [("//bazel/tests:relay_flat_oci", chart_digest)],
        ("//bazel/tests:image_index", "supplied", *index_image),
    )

    def resources(archive, release, overrides):
        rendered = run(
            HELM,
            "template",
            release,
            archive,
            "--namespace",
            "packaged",
            "-f",
            source / "ci/lint-values.yaml",
            "--set",
            "image.tag=",
            *overrides,
        )
        return [line for line in rendered.splitlines() if not line.lstrip().startswith(("# Source:", "helm.sh/chart:"))]

    for release in (RELAY, flat_name, "custom", "r" * 53):
        for overrides in (
            [],
            ["--set", "nameOverride="],
            ["--set", "nameOverride=relay"],
            ["--set", "nameOverride=relay,fullnameOverride=chosen"],
        ):
            check(
                resources(original, release, overrides) == resources(flat, release, overrides),
                "flat relay package changed resource names, selectors or configuration",
            )
    # Helm substitutes dependency aliases into .Chart.Name. Preserve each alias
    # independently so two relay dependencies cannot collide in one release.
    for archive, name in ((original, RELAY), (flat, flat_name)):
        parent = TMP / (name + "-parent")
        (parent / "charts").mkdir(parents=True)
        shutil.copyfile(archive, parent / "charts" / archive.name)
        version = json.loads(metadata)["version"]
        values = yaml_json((source / "ci/lint-values.yaml").read_text())
        values["image"]["tag"] = ""
        for aliases in ((None,), ("east", "west", flat_name, RELAY)):
            dependencies = []
            for alias in aliases:
                dependency = {"name": name, "version": version}
                if alias:
                    dependency["alias"] = alias
                dependencies.append(dependency)
            names = {alias or name for alias in aliases}
            (parent / "Chart.yaml").write_text(
                json.dumps(
                    {"apiVersion": "v2", "name": "relay-parent", "version": "1.0.0", "dependencies": dependencies}
                )
            )
            (parent / "values.yaml").write_text(json.dumps({key: values for key in names}))
            rendered = run(HELM, "template", "parent", parent, "--namespace", "packaged")
            output = parent / "rendered.yaml"
            output.write_text(rendered)
            documents = json.loads(run(YQ, "eval-all", "-o=json", "[.]", output))
            workloads = [d for d in documents if d and d.get("kind") == "Deployment"]
            check(len(workloads) == len(names), "unexpected number of relay dependency workloads")
            check(
                {d["metadata"]["name"] for d in workloads} == {"parent-" + key for key in names},
                "relay dependency names changed or collided",
            )
            check(
                {d["spec"]["selector"]["matchLabels"]["app.kubernetes.io/name"] for d in workloads} == names,
                "relay dependency selectors changed or collided",
            )


def main():
    HOME.mkdir()
    (HOME / "kubeconfig").write_text("")
    app_source, bootstrap_source = source_chart("APP_SOURCE"), source_chart("BOOTSTRAP_SOURCE")
    relay_source = source_chart("RELAY_SOURCE")
    relay, relay_meta, _ = check_package("RELAY", RELAY, relay_source, {"ci"})
    relay_pinned, relay_pinned_meta, _ = check_package(
        "RELAY_PINNED", RELAY, relay_source, {"ci"}, image=image_root("IMAGE_INDEX")[1]
    )
    check_pinned_render(relay_pinned, relay_pinned_meta, relay_source, f"agent@{image_root('IMAGE_INDEX')[1]}")
    check_chart_oci("RELAY_OCI", relay, relay_meta, json.loads(relay_meta)["version"])
    check_relay_flat(relay_source, relay_pinned)

    app, app_meta, _ = check_package("APP", APP, app_source, {"ci"})
    bootstrap, bootstrap_meta, _ = check_package("BOOTSTRAP", BOOTSTRAP, bootstrap_source, {"ci", "tests"})
    # An explicit version wins over the digest version.
    override, override_meta, _ = check_package(
        "OVERRIDE",
        BOOTSTRAP,
        bootstrap_source,
        {"ci", "tests"},
        {"version": "1.2.3+build.1", "appVersion": "2.0.0"},
        image=image_root("IMAGE_MANIFEST")[1],
    )
    # Without app_version, the appVersion is the explicit version in tag form.
    check_package(
        "BOOTSTRAP_EXPLICIT_VERSION",
        BOOTSTRAP,
        bootstrap_source,
        {"ci", "tests"},
        {"version": "1.2.3+build.1", "appVersion": "1.2.3_build.1"},
        image=image_root("IMAGE_MANIFEST")[1],
    )
    check(env_path("BOOTSTRAP_AGAIN").read_bytes() == bootstrap.read_bytes(), "two packaging actions differ")

    app_tag = json.loads(app_meta)["version"].replace("+", "_")
    bootstrap_tag = json.loads(bootstrap_meta)["version"].replace("+", "_")
    app_digest = check_chart_oci("APP_OCI", app, app_meta, app_tag)
    bootstrap_digest = check_chart_oci("BOOTSTRAP_OCI", bootstrap, bootstrap_meta, bootstrap_tag)
    override_digest = check_chart_oci("OVERRIDE_OCI", override, override_meta, "1.2.3_build.1")
    check(env_layout("BOOTSTRAP_OCI_AGAIN")[1] == bootstrap_digest, "two chart OCI actions differ")

    charts = {APP: app_digest, BOOTSTRAP: bootstrap_digest}
    check_bundle("CHARTS_BUNDLE", charts)
    check_bundle("BUNDLE_WITH_MANIFEST", {BOOTSTRAP: override_digest}, image_root("IMAGE_MANIFEST"))

    targets = [(APP_OCI_TARGET, app_digest), (BOOTSTRAP_OCI_TARGET, bootstrap_digest)]
    check_provenance("CHARTS_BUNDLE", "//:charts_bundle", targets)
    group = env_path("CHARTS_BUNDLE_PROVENANCE")
    check(group == statement_path("CHARTS_BUNDLE"), "the provenance output group is not the default statement")
    override_targets = [(OVERRIDE_OCI_TARGET, override_digest)]
    check_provenance(
        "BUNDLE_WITH_MANIFEST",
        "//bazel/tests:bundle_with_manifest",
        override_targets,
        ("//bazel/tests:image_manifest", "supplied", *image_root("IMAGE_MANIFEST")),
    )
    check_provenance(
        "BUNDLE_WITH_MANIFEST_LOCAL",
        "//bazel/tests:bundle_with_manifest_local",
        override_targets,
        ("//bazel/tests:image_manifest", "local-build-target", *image_root("IMAGE_MANIFEST")),
    )
    manifest_digest = env_layout("BUNDLE_WITH_MANIFEST")[1]
    check(env_layout("BUNDLE_WITH_MANIFEST_LOCAL")[1] == manifest_digest, "the declared acquisition changed the bundle")
    check_pinned(app_source, bootstrap_source)

    chart = layout_inputs("BOOTSTRAP_OCI")
    check_writer(chart, layout_inputs("APP_OCI"), env_path("IMAGE_INDEX"))
    print("artifacts_test passed")


if __name__ == "__main__":
    main()
