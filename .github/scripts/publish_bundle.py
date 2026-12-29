#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify an isolated build and publish it using the trusted checkout's OCI launcher."""

import argparse
import base64
import contextlib
import io
import json
import os
import re
import stat
import subprocess
import sys
import tarfile
import tempfile
from http import HTTPStatus
from pathlib import Path

# Import only from the trusted checkout, independent of the selected source.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "helm/bazel"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "helm/bazel/private"))
import attest
import oci
import publish
from oci_spec import ROLE, SEMVER, TITLE, VERSION

IMAGE = "remediation-orchestrator-image"
AGENT_IMAGE = "remediation-orchestrator-relay-agent"
AGENT_CHARTS = {"maestro-relay-agent"}
CHARTS = {"remediation-orchestrator", "remediation-orchestrator-bootstrap"}
REVISION = "org.opencontainers.image.revision"
REGISTRY = re.compile(r"nvcr\.io/[a-z0-9][a-z0-9._-]*/[a-z0-9][a-z0-9._-]*")


def check_files(directory):
    """The builder has stopped. Refuse links and devices before opening any output."""
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise ValueError("expected a directory")
    for path in directory.iterdir():
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            check_files(path)
        elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unexpected file type")


def check_chart(path, yq, name, metadata, image_digest):
    # Read precisely the two files Helm consumes, without extracting the archive.
    with tarfile.open(path, "r:gz") as archive:
        files = {}
        seen = set()
        for entry in archive:
            # Reject alternate spellings of files that Helm normalizes on load.
            parts = entry.name.split("/")
            if (
                not entry.isreg()
                or parts[0] != name
                or len(parts) < 2
                or "\\" in entry.name
                or any(part in ("", ".", "..") for part in parts)
                or entry.name in seen
                or entry.name == name + "/requirements.yaml"
            ):
                raise ValueError("unexpected chart entry")
            seen.add(entry.name)
            if entry.name in (name + "/Chart.yaml", name + "/values.yaml"):
                if entry.size > 4 * 1024 * 1024:
                    raise ValueError("invalid chart file")
                result = subprocess.run(
                    [yq, "--output-format=json", ".", "-"],
                    input=archive.extractfile(entry).read(),
                    capture_output=True,
                    check=True,
                    timeout=30,
                    env={},
                )
                files[entry.name] = json.loads(result.stdout)
    if files[name + "/Chart.yaml"] != metadata:
        raise ValueError("chart metadata mismatch")
    image = files[name + "/values.yaml"]["image"]
    if image["digest"] != image_digest or image["tag"] != "":
        raise ValueError("chart does not pin the bundled image")


def verify(bundle, scratch, sha, version, yq, expected_charts, expected_entrypoint):
    if not re.fullmatch("[0-9a-f]{40}", sha) or not SEMVER.fullmatch(version):
        raise ValueError("invalid revision or version")
    check_files(bundle.parent)
    statement = bundle.with_suffix(".provenance.json")
    root, index = attest.check_subject(statement, bundle, bundle.with_suffix(".digest"))
    children = index["manifests"]
    images = [d for d in children if d["annotations"][ROLE] == "image"]
    charts = [d for d in children if d["annotations"][ROLE] == "chart"]
    if (
        len(children) != len(expected_charts) + 1
        or len(images) != 1
        or {d["annotations"][TITLE] for d in charts} != expected_charts
    ):
        raise ValueError("expected one image and its publication charts")

    # Rebuild the outer layout from the verified root. Never let the builder's
    # index.json choose what the authenticated ORAS process reads from disk.
    layout = oci.Layout(scratch / "verified")
    descriptor = {
        "mediaType": oci.INDEX,
        "artifactType": oci.BUNDLE_TYPE,
        "digest": root,
        "size": (bundle / "blobs/sha256" / oci.hex_of(root)).stat().st_size,
    }
    layout.copy_graph(bundle, descriptor)
    digest = scratch / "verified.digest"
    layout.finish(descriptor, digest, children)

    def blob(desc):
        return layout.blobs / oci.hex_of(desc["digest"])

    def document(desc):
        return json.loads(blob(desc).read_bytes())

    image = images[0]
    if image["mediaType"] not in oci.INDEX_TYPES:
        raise ValueError("expected a multi-platform index")
    oci.check_image(layout, image)
    platforms = []
    for child in document(image)["manifests"]:
        if child["mediaType"] not in oci.MANIFEST_TYPES:
            raise ValueError("unexpected platform manifest")
        config = document(document(child)["config"])
        platform = child["platform"]
        if (config["os"], config["architecture"]) != (platform["os"], platform["architecture"]):
            raise ValueError("platform mismatch")
        # A chart can pin the wrong component's image and still match its digest.
        if config["config"]["Entrypoint"] != expected_entrypoint:
            raise ValueError("unexpected image entrypoint")
        platforms.append((platform["os"], platform["architecture"]))
    if sorted(platforms) != [("linux", "amd64"), ("linux", "arm64")]:
        raise ValueError("expected linux/amd64 and linux/arm64")

    for chart in charts:
        name = chart["annotations"][TITLE]
        if chart["mediaType"] != oci.MANIFEST or chart["annotations"][VERSION] != version:
            raise ValueError("unexpected chart descriptor")
        manifest = document(chart)
        (layer,) = manifest["layers"]
        if manifest["config"]["mediaType"] != oci.HELM_CONFIG or layer["mediaType"] != oci.HELM_CHART:
            raise ValueError("unexpected Helm media type")
        if (
            manifest["annotations"][TITLE] != name
            or manifest["annotations"][VERSION] != version
            or layer["annotations"][TITLE] != f"{name}-{version}.tgz"
        ):
            raise ValueError("chart manifest disagrees with its repository or version")
        metadata = document(manifest["config"])
        if (metadata["name"], metadata["version"], metadata["appVersion"], metadata["annotations"][REVISION]) != (
            name,
            version,
            version,
            sha,
        ):
            raise ValueError("unexpected chart identity or source")
        check_chart(blob(layer), yq, name, metadata, image["digest"])
    return layout.root, statement, digest


def registry_failure(error):
    """Return only fixed labels. ORAS errors can contain private URLs and headers."""
    if isinstance(error, PermissionError):
        return "local permission denied"
    if isinstance(error, FileNotFoundError):
        return "local file or executable missing"
    if isinstance(error, OSError):
        return "local OS error"
    if not isinstance(error, attest.Refused):
        return "registry operation failed"

    message = str(error)
    if message.startswith("nothing was published;"):
        return "tag already holds a different digest"
    if re.fullmatch(r"\S+ resolves to \S+ after the copy, not \S+", message) or re.fullmatch(
        r"\S+ serves bytes that do not match its digest", message
    ):
        return "registry digest verification failed"

    # Match ORAS's error fields, never keywords in a reference, URL or free-form detail.
    prefix = re.match(r"oras (?:resolve|cp to|manifest fetch) \S+ failed: ", message)
    if not prefix:
        return "registry operation failed"
    detail = message[prefix.end() :]
    response = re.match(r'Error (?:response from registry|from destination registry for "[^"]+"): ', detail)
    if response:
        body = detail[response.end() :]
        status = re.match(r'[A-Z]+ "[^"]+": response status code ([45][0-9]{2}):', body)
        if status:
            try:
                code = HTTPStatus(int(status[1]))
            except ValueError:
                return "registry operation failed"
            return f"HTTP {code.value} {code.phrase}"

        # ORAS can report an OCI error without exposing the HTTP response status.
        code_name = body.partition(":")[0].upper().replace(" ", "_")
        if code_name in (
            "UNAUTHORIZED",
            "DENIED",
            "FORBIDDEN",
            "INSUFFICIENT_SCOPE",
            "MANIFEST_INVALID",
            "MANIFEST_UNKNOWN",
            "TOOMANYREQUESTS",
        ):
            return f"registry reported {code_name}"
    elif detail.startswith("Error: ") and detail.endswith((": context deadline exceeded", ": i/o timeout")):
        return "registry request timed out"
    return "registry operation failed"


def run(args):
    key = os.environ.pop("NGC_API_KEY", "")
    registry = os.environ.pop("NVCR_REGISTRY", "")
    if not key.strip() or not REGISTRY.fullmatch(registry):
        raise SystemExit("Check the publishing environment's registry and service key.")
    with tempfile.TemporaryDirectory() as directory:
        scratch = Path(directory)
        try:
            verified = []
            for bundle, image, charts, entrypoint, name in (
                (args.bundle, IMAGE, CHARTS, ["/bin/maestro"], "server"),
                (args.agent_bundle, AGENT_IMAGE, AGENT_CHARTS, ["/bin/agent"], "agent"),
            ):
                layout, statement, digest = verify(
                    bundle, scratch / name, args.sha, args.version, args.yq, charts, entrypoint
                )
                root, index = attest.check_subject(statement, layout, digest)
                options, _, _ = publish.parse_arguments(
                    ["--image-repository", f"{registry}/{image}", "--chart-prefix", registry]
                )
                verified.append((layout, root, publish.plan(options, root, index), name))
            references = [d.reference for _, _, destinations, _ in verified for d in destinations]
            if len(references) != len(set(references)):
                raise ValueError("publication destinations collide")
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
            tarfile.TarError,
            attest.Refused,
            subprocess.SubprocessError,
        ):
            # Never relay untrusted filenames or archive contents to the Actions runner.
            raise SystemExit("Bundle integrity, platform, revision or chart pin verification failed.") from None

        # ORAS reads Docker-compatible credentials. Neither credentials nor
        # private registry references belong in public logs or job artifacts.
        config = scratch / "config.json"
        auth = base64.b64encode(("$oauthtoken:" + key).encode()).decode()
        config.touch(mode=0o600)
        config.write_text(json.dumps({"auths": {"nvcr.io": {"auth": auth}}}))
        client = publish.Oras(args.oras, False, str(config))
        # Check every destination before copying any component. Only report
        # package names validated against the allowlists above.
        with contextlib.redirect_stdout(io.StringIO()):
            for phase in ("preflight", "copy and verify"):
                for layout, _, destinations, name in verified:
                    for item in destinations:
                        try:
                            if phase == "preflight":
                                publish.preflight(client, layout, [item], False)
                            else:
                                publish.copy_all(client, layout, [item])
                        except (attest.Refused, OSError, ValueError) as error:
                            artifact = item.name or name + " image"
                            reason = registry_failure(error)
                            raise SystemExit(f"Publication failed during {phase} for {artifact}: {reason}.") from None
        print(f"Source {args.sha} version {args.version}")
        for _, root, destinations, name in verified:
            print(name, "bundle", root)
            for item in destinations:
                print(item.name or name + " image", item.digest, item.status)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for option in ("bundle", "agent-bundle", "oras", "yq"):
        parser.add_argument("--" + option, required=True, type=Path)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--version", required=True)
    run(parser.parse_args())
