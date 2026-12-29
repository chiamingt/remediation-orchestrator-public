# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Packages one Helm chart with the pinned Helm and yq; the action behind nro_helm_package.

Stages the declared sources offline, records the stamped source revision as a Chart.yaml
annotation, optionally pins values.yaml to an image digest and derives the chart version
from the NRO release version or the image digest, with the version's tag form as
appVersion, sorts subcharts for reproducible archives, and writes the
packaged Chart.yaml as JSON. Contract:
docs/reference/bazel-rules.md, nro_helm_package.
"""

import argparse
import gzip
import io
import json
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

from oci_spec import SEMVER, SHA256, digest_version, read_root, version_tag

# A full SHA-1 or SHA-256 Git object name, as git rev-parse HEAD prints it.
REVISION = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")
REVISION_ANNOTATION = "org.opencontainers.image.revision"


def fail(message):
    print(f"nro_helm_package: {message}", file=sys.stderr)
    sys.exit(1)


def run(args, env):
    try:
        return subprocess.run(args, env=env, capture_output=True, text=True, check=True).stdout
    except OSError as error:
        fail(f"{args[0]}: {error}")
    except subprocess.CalledProcessError as error:
        fail(f"{' '.join(args[:2])} failed (exit {error.returncode}):\n{error.stderr or error.stdout}")


def image_digest(layout):
    """The root digest that the OCI image layout's index.json names."""
    try:
        digest = read_root(layout).get("digest")
    except ValueError as error:
        fail(str(error))
    if not isinstance(digest, str) or not SHA256.fullmatch(digest):
        fail(f"image layout {layout}: unsupported root digest {digest}")
    return digest


def yaml_json(yq, path, env):
    return json.loads(run([yq, "--output-format=json", ".", str(path)], env))


def pin_values(yq, chart, digest, env):
    """Sets image.digest and empties image.tag in the staged values.yaml.

    yq expands aliases first, so the pin does not rewrite an anchor that other values
    share, and merges the documents as Helm does, so a later one cannot override it.
    """
    values_yaml = chart / "values.yaml"
    normalize = "explode(.) as $doc ireduce ({}; . * $doc)"
    command = [yq, "eval-all", "--yaml-fix-merge-anchor-to-spec"]
    values = (
        json.loads(run([*command, "--output-format=json", normalize, str(values_yaml)], env))
        if values_yaml.is_file()
        else None
    )
    image = values.get("image") if isinstance(values, dict) else None
    if not isinstance(image, dict) or "digest" not in image:
        fail("values.yaml has no image.digest value to set")
    run([*command, "--inplace", f'{normalize} | .image.digest = "{digest}" | .image.tag = ""', str(values_yaml)], env)


def stable_value(status, key):
    """The value of key in Bazel stable status text; None without that key."""
    for line in status.splitlines():
        name, _, value = line.partition(" ")
        if name == key:
            return value
    return None


def chart_version(source, digest, status=None):
    """The version of a chart pinned to digest: STABLE_NRO_VERSION from the stable status text,
    or else source as a digest_version."""
    release = stable_value(status, "STABLE_NRO_VERSION") if status is not None else None
    if release is not None:
        if not SEMVER.fullmatch(release):
            fail(f"stable status STABLE_NRO_VERSION {release} is not SemVer")
        return release
    if not isinstance(source, str):
        fail(f"Chart.yaml version {source} is not SemVer")
    return digest_version(source, digest)


def annotate_revision(yq, chart, status, env):
    """Records STABLE_NRO_REVISION from the stable status text as the staged Chart.yaml's
    org.opencontainers.image.revision annotation, replacing a source value; without the
    key, Chart.yaml stays unchanged."""
    revision = stable_value(status, "STABLE_NRO_REVISION")
    if revision is None:
        return
    if not REVISION.fullmatch(revision):
        fail(f"stable status STABLE_NRO_REVISION {revision} is not a full Git commit")
    expression = f'.annotations["{REVISION_ANNOTATION}"] = "{revision}"'
    run([yq, "eval", "--inplace", expression, str(chart / "Chart.yaml")], env)


def copy_ordered(archive, destination):
    """Copies Helm's archive, rewritten in a stable order when it holds two or more subcharts.

    Helm 4 writes subcharts in the random order of a Go map. A member's dependency chain is
    the subchart names after each charts/ segment below the chart root directory:
    parent/charts/a/charts/b/values.yaml has ("a", "b"). With two or more distinct non-empty
    chains, the members are stable-sorted by chain, keeping their headers and contents, and
    gzipped without a time or file name, so the bytes depend only on the members.
    """

    def chain(name):
        parts = PurePosixPath(name).parts[1:]
        names = []
        while len(parts) > 1 and parts[0] == "charts":
            names.append(parts[1])
            parts = parts[2:]
        return tuple(names)

    with tarfile.open(archive, "r:gz") as tar:
        members = tar.getmembers()
        chains = [chain(member.name) for member in members]
        rewrite = len(set(chains) - {()}) >= 2
        if rewrite:
            contents = [tar.extractfile(member).read() if member.isreg() else None for member in members]
    if not rewrite:
        shutil.copyfile(archive, destination)
        return
    order = sorted(range(len(members)), key=chains.__getitem__)
    with (
        open(destination, "wb") as raw,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed,
        tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as out,
    ):
        for index in order:
            data = contents[index]
            out.addfile(members[index], None if data is None else io.BytesIO(data))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--helm", required=True, type=Path)
    parser.add_argument("--yq", required=True, type=Path)
    parser.add_argument("--chart-root", required=True)
    parser.add_argument("--chart-name")
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--metadata", required=True, type=Path)
    parser.add_argument("--version")
    parser.add_argument("--app-version")
    parser.add_argument("--image-layout", type=Path)
    parser.add_argument("--stable-status", type=Path)
    parser.add_argument("sources", nargs="*")
    args = parser.parse_args()

    # The scratch tree sits in the action's working directory, so Bazel removes it
    # with the sandbox even when the action is killed.
    with tempfile.TemporaryDirectory(prefix="nro-chart-", dir=Path.cwd()) as scratch:
        work = Path(scratch)
        for relative, source in zip(args.sources[::2], args.sources[1::2]):
            target = work / "src" / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            # Bazel stages inputs as symbolic links; copy their contents.
            shutil.copyfile(source, target)
        chart = work / "src" / args.chart_root
        home = work / "home"
        env = {
            "HOME": str(home),
            "HELM_CACHE_HOME": str(home / "cache"),
            "HELM_CONFIG_HOME": str(home / "config"),
            "HELM_DATA_HOME": str(home / "data"),
            "KUBECONFIG": str(home / "kubeconfig"),
            # Helm writes this time into every archive entry.
            "SOURCE_DATE_EPOCH": "0",
        }
        yq = str(args.yq.resolve())
        if args.chart_name:
            # Rename the staged package before Helm derives its archive root and
            # before the OCI writer creates the config, descriptors and provenance.
            if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", args.chart_name):
                fail("invalid packaged chart name")
            run([yq, "eval", "--inplace", f'.name = "{args.chart_name}"', str(chart / "Chart.yaml")], env)
        version = args.version
        app_version = args.app_version
        status = args.stable_status.read_text() if args.stable_status else None
        if status is not None:
            annotate_revision(yq, chart, status, env)
        if args.image_layout is not None:
            digest = image_digest(args.image_layout)
            pin_values(yq, chart, digest, env)
            if version is None:
                source = yaml_json(yq, chart / "Chart.yaml", env)
                version = chart_version(source.get("version") if isinstance(source, dict) else None, digest, status)
            if app_version is None:
                # The tag that nro_oci_publish pushes the bundled image under by default.
                app_version = version_tag(version)
        command = [str(args.helm.resolve()), "package", str(chart), "--destination", str(work / "out")]
        if version is not None:
            command += ["--version", version]
        if app_version is not None:
            command += ["--app-version", app_version]
        run(command, env)
        (archive,) = (work / "out").glob("*.tgz")
        copy_ordered(archive, args.archive)

        chart_yaml = work / "Chart.yaml"
        with tarfile.open(args.archive, "r:gz") as tar:
            top = PurePosixPath(tar.next().name).parts[0]
            chart_yaml.write_bytes(tar.extractfile(f"{top}/Chart.yaml").read())
        metadata = yaml_json(yq, chart_yaml, env)
    args.metadata.write_text(json.dumps(metadata, ensure_ascii=False, separators=(",", ":"), sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
