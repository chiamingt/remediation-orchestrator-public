#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Release candidates and source publication for the projected GitHub repository."""

import argparse
import hashlib
import http.client
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


VERSION = r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
TAG = re.compile(rf"v{VERSION}(?:-rc\.([1-9][0-9]*))?\Z")
ARCHIVE = "nro-source.tar.gz"
SBOM = "nro-source-sbom.cdx.json"
PROVENANCE = "provenance.json"
CHECKSUMS = "SHA256SUMS"
SIGNATURE = "SHA256SUMS.sig"
ASSETS = (ARCHIVE, SBOM, PROVENANCE, CHECKSUMS, SIGNATURE)
SIGNER = "nro-release"
SIGNATURE_NAMESPACE = "nro-source-release"
COMMAND_TIMEOUT = 30
TRANSFER_TIMEOUT = 120
SBOM_TIMEOUT = 300
DOWNLOAD_TIMEOUT = 60
DOWNLOAD_ATTEMPTS = 3


def parse_tag(tag):
    match = TAG.fullmatch(tag)
    if not match:
        raise ValueError("expected vX.Y.Z or vX.Y.Z-rc.N")
    return ".".join(match.groups()[:3]), int(match[4]) if match[4] else None


def git(*args, timeout=COMMAND_TIMEOUT):
    return subprocess.run(["git", *args], check=True, text=True, capture_output=True, timeout=timeout).stdout.strip()


def ancestor(before, after):
    result = subprocess.run(
        ["git", "merge-base", "--is-ancestor", before, after], capture_output=True, timeout=COMMAND_TIMEOUT
    )
    if result.returncode not in (0, 1):
        raise RuntimeError("could not inspect release ancestry")
    return result.returncode == 0


class GitHub:
    def __init__(self):
        self.repo = os.environ["GITHUB_REPOSITORY"]
        self.token = os.environ["GH_TOKEN"]
        if not self.token:
            raise ValueError("GH_TOKEN must be configured")
        self.api_url = os.environ["GITHUB_API_URL"]
        self.url = f"{self.api_url}/repos/{self.repo}"

    def request(self, method, path, payload=None, missing_ok=False, *, repository=True):
        base_url = self.url if repository else self.api_url
        request = urllib.request.Request(
            base_url + path,
            data=json.dumps(payload).encode() if payload is not None else None,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
            },
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return None if response.status == 204 else json.load(response)
        except urllib.error.HTTPError as error:
            if missing_ok and error.code == 404:
                return None
            raise RuntimeError(f"GitHub {method} {path}: HTTP {error.code}") from error

    def ref_object(self, name):
        value = self.request("GET", "/git/ref/" + urllib.parse.quote(name, safe="/"), missing_ok=True)
        return value["object"] if value is not None else None

    def ref(self, name):
        obj = self.ref_object(name)
        if obj is None:
            return None
        while obj["type"] == "tag":
            obj = self.request("GET", "/git/tags/" + obj["sha"])["object"]
        if obj["type"] != "commit":
            raise ValueError(f"{name} must refer to a commit")
        return obj["sha"]

    def ensure_ref(self, name, sha):
        existing = self.ref(name)
        if existing is not None:
            if existing != sha:
                raise ValueError(f"{name} already points to a different commit")
            return
        self.request("POST", "/git/refs", {"ref": "refs/" + name, "sha": sha})

    def pages(self, path, *, repository=True):
        for page in range(1, 10000):
            values = self.request(
                "GET", f"{path}{'&' if '?' in path else '?'}per_page=100&page={page}", repository=repository
            )
            yield from values
            if len(values) < 100:
                return
        raise RuntimeError("GitHub pagination limit exceeded")

    def ssh_signing_keys(self, account_id):
        login = self.request("GET", f"/user/{account_id}", repository=False)["login"]
        path = f"/users/{urllib.parse.quote(login, safe='')}/ssh_signing_keys"
        return [entry["key"] for entry in self.pages(path, repository=False)]

    def download_asset(self, asset_id, output):
        request = urllib.request.Request(f"{self.url}/releases/assets/{asset_id}")
        request.add_header("Accept", "application/octet-stream")
        request.add_unredirected_header("Authorization", f"Bearer {self.token}")
        transient_errors = (TimeoutError, ConnectionError, http.client.IncompleteRead)
        for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
            started = time.monotonic()
            try:
                with (
                    urllib.request.urlopen(request, timeout=DOWNLOAD_TIMEOUT) as response,
                    output.open("wb") as contents,
                ):
                    shutil.copyfileobj(response, contents)
                    size = contents.tell()
                    length = response.headers.get("Content-Length")
                    if length is not None and size != int(length):
                        raise ConnectionError(f"expected {length} bytes, downloaded {size}")
            except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead) as error:
                if isinstance(error, urllib.error.HTTPError):
                    retry = error.code in {408, 500, 502, 503, 504}
                    error.close()
                else:
                    reason = error.reason if isinstance(error, urllib.error.URLError) else error
                    retry = isinstance(reason, transient_errors)
                if not retry or attempt == DOWNLOAD_ATTEMPTS:
                    raise
                print(f"Retrying download of {output.name} after attempt {attempt}: {error}", flush=True)
                time.sleep(2 ** (attempt - 1))
            else:
                print(f"Downloaded {output.name} ({size} bytes) in {time.monotonic() - started:.1f}s", flush=True)
                return


def release_tags():
    tags = []
    for tag in git("tag", "--list", "v*").splitlines():
        if TAG.fullmatch(tag):
            tags.append((tag, *parse_tag(tag)))
    return tags


class UnverifiedCandidateTag(ValueError):
    """The candidate tag is unavailable or lacks a verified signature for a commit."""


def signed_candidate_sha(api, tag):
    ref = api.ref_object("tags/" + tag)
    if not ref:
        raise UnverifiedCandidateTag(f"candidate tag {tag} does not exist")
    if ref["type"] != "tag":
        raise UnverifiedCandidateTag(f"candidate tag {tag} must be a signed annotated tag")
    annotated = api.request("GET", "/git/tags/" + ref["sha"])
    target = annotated["object"]
    if annotated["tag"] != tag or target["type"] != "commit":
        raise UnverifiedCandidateTag(f"candidate tag {tag} must have a matching name and point directly to a commit")
    verification = annotated.get("verification") or {}
    if verification.get("verified") is not True:
        raise UnverifiedCandidateTag(
            f"GitHub could not verify the signature on {tag}: {verification.get('reason', 'unknown')}"
        )
    return target["sha"]


def validate_candidate(api, tag, *, sha):
    version, rc = parse_tag(tag)
    if rc is None:
        raise ValueError("promotion requires an existing release-candidate tag")
    branch_sha = api.ref("heads/release/" + version)
    first = api.ref(f"tags/v{version}-rc.1")
    if not sha or not branch_sha or not first:
        raise ValueError("release candidate, first candidate, and release branch must exist")
    if not ancestor(first, sha) or not ancestor(sha, branch_sha):
        raise ValueError("candidate is outside its release branch history")
    return version, sha


def prepare(api, tag):
    version, rc = parse_tag(tag)
    sha = api.ref("tags/" + tag) if rc is None else signed_candidate_sha(api, tag)
    if not sha:
        raise ValueError("the selected tag does not exist")
    if rc is not None:
        branch = "heads/release/" + version
        if api.ref(branch) is None:
            if rc != 1:
                raise ValueError(
                    f"only v{version}-rc.1 can create release/{version}. See Retry and Recovery in RELEASE.md."
                )
            if api.ref("tags/v" + version):
                raise ValueError("cannot start a candidate branch for a stable version")
            main = api.ref("heads/main")
            if not main or not ancestor(sha, main):
                raise ValueError("the first release candidate must belong to main")
            api.ensure_ref(branch, sha)
        validate_candidate(api, tag, sha=sha)
        return {"tag": tag, "version": version, "sha": sha}
    for name, base, number in release_tags():
        if base != version or number is None:
            continue
        try:
            candidate_sha = signed_candidate_sha(api, name)
        except UnverifiedCandidateTag:
            continue
        if candidate_sha == sha:
            validate_candidate(api, name, sha=sha)
            return {"tag": tag, "version": version, "sha": sha, "candidate": name}
    raise ValueError(
        "stable tag must identify an existing release candidate with a verified signature at the same commit"
    )


def previous_stable_tag(version):
    """Find the patch predecessor, or return None for a minor release."""
    major, minor, patch = map(int, version.split("."))
    if patch == 0:
        return None
    previous_stable = []
    for tag, base, rc in release_tags():
        if rc is None and base.startswith(f"{major}.{minor}."):
            previous_patch = int(base.rsplit(".", 1)[1])
            if previous_patch < patch:
                previous_stable.append((previous_patch, tag))
    if not previous_stable:
        raise ValueError(f"patch release v{version} requires an earlier stable tag in {major}.{minor}")
    return max(previous_stable)[1]


def validate_patch_base(api, version):
    previous_tag = previous_stable_tag(version)
    if previous_tag is None:
        return
    previous_sha = api.ref("tags/" + previous_tag)
    first_candidate = api.ref(f"tags/v{version}-rc.1")
    if not previous_sha or not first_candidate or not ancestor(previous_sha, first_candidate):
        raise ValueError(f"patch candidate must descend from the previous stable tag {previous_tag}")


def select_release(api, tag, expected_sha, tag_pusher_id):
    version, rc = parse_tag(tag)
    if rc is not None or not re.fullmatch(r"[0-9a-f]{40}", expected_sha):
        raise ValueError("promotion requires a stable tag push with a full commit SHA")
    oid = stable_tag_object(api, tag)
    if oid is None:
        raise ValueError("stable tag is missing")
    if not re.fullmatch(r"[1-9][0-9]*", tag_pusher_id):
        raise ValueError("promotion requires the actor who pushed the stable tag")
    keys = api.ssh_signing_keys(tag_pusher_id)
    if not keys:
        raise ValueError(f"GitHub account {tag_pusher_id} has no registered SSH signing keys")
    with tempfile.TemporaryDirectory() as directory:
        signers = Path(directory) / "maintainer_signers"
        signers.write_text("".join(f"tag-pusher {' '.join(key.split()[:2])}\n" for key in keys))
        verify_tag(tag, expected_sha, oid, signers)
    result = prepare(api, tag)
    if result["sha"] != expected_sha:
        raise ValueError("stable tag changed after the triggering push")
    releases = list(api.pages("/releases"))
    current = [release for release in releases if release["tag_name"] == tag]
    if any(release.get("draft") is not True for release in current):
        raise ValueError("this version has already been published")
    validate_patch_base(api, version)
    return {**result, "tag_object": oid, "retry": bool(current)}


def check_candidate(api, tag):
    version, rc = parse_tag(tag)
    if rc is None:
        raise ValueError("candidate checks require an RC tag")
    if api.ref("tags/v" + version):
        raise ValueError("stable release branches are closed")
    result = prepare(api, tag)
    if rc > 1:
        previous = api.ref(f"tags/v{version}-rc.{rc - 1}")
        if not previous or not ancestor(previous, result["sha"]):
            raise ValueError("RC tags must be sequential and follow the previous candidate")
    custom_notes(version, result["sha"], required=False)
    for workflow in (
        "ci.yml",
        "helm.yml",
        "minislurm.yml",
        "license-check.yml",
        "license-headers.yml",
        "secret-scan.yml",
        "codeql.yml",
    ):
        api.request("POST", f"/actions/workflows/{workflow}/dispatches", {"ref": tag})
    # Run the trusted publisher on main with the verified candidate revision.
    if version != "0.0.0":
        api.request(
            "POST",
            "/actions/workflows/dsx-publish.yml/dispatches",
            {"ref": "main", "inputs": {"tag": tag, "sha": result["sha"]}},
        )
    return result


def custom_notes(version, sha, *, required=True):
    """Read this version's notes; early candidates may omit the file."""
    parse_tag("v" + version)
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("release notes require the approved commit SHA")
    path = f"release-notes/v{version}.md"
    entry = git("ls-tree", sha, "--", path)
    if not entry:
        if required:
            raise ValueError(f"{path} is required in the approved candidate")
        return None
    if entry.split()[0] not in ("100644", "100755") or entry.split()[1] != "blob":
        raise ValueError(f"{path} must be a regular Markdown file")
    notes = subprocess.run(
        ["git", "show", f"{sha}:{path}"], check=True, capture_output=True, timeout=COMMAND_TIMEOUT
    ).stdout.decode("utf-8")
    if not notes.strip():
        raise ValueError(f"{path} must not be empty")
    return notes


def catalog_reference(sha, retry):
    """Select a verified catalog revision for new releases and publication retries."""
    catalog_ref = sha
    entry = git("ls-tree", sha, "--", "MODULES.md").split()
    if not entry or entry[0] not in {"100644", "100755"}:
        if not retry:
            raise ValueError("release candidate must contain a regular MODULES.md file")
        # Old tags stay fixed; retry notes link to the trusted helper revision.
        catalog_ref = git("rev-parse", "HEAD")
        entry = git("ls-tree", catalog_ref, "--", "MODULES.md").split()
        if not entry or entry[0] not in {"100644", "100755"}:
            raise ValueError("trusted workflow revision must contain a regular MODULES.md file")
    return catalog_ref


def release_notes(api, tag, expected_sha, tag_pusher_id, output):
    """Verify the pushed stable tag and prepare the draft release notes."""
    selected = select_release(api, tag, expected_sha, tag_pusher_id)
    version, sha = selected["version"], selected["sha"]
    notes = custom_notes(version, sha)
    catalog_ref = catalog_reference(sha, selected["retry"])
    lifecycle = (
        "### Project lifecycle\n\n"
        "Remediation Orchestrator is Experimental and intended for evaluation.\n"
        "Interfaces, configuration, and behavior may change incompatibly.\n"
        "Modules inherit Experimental unless they declare a lifecycle override.\n"
        "Review effective lifecycles and prerequisites in\n"
        f"[the module catalog](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/{catalog_ref}/MODULES.md).\n"
        "A stable release tag does not promote Experimental modules to Stable."
    )
    run_url = f"{os.environ['GITHUB_SERVER_URL']}/{api.repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    guide = f"{os.environ['GITHUB_SERVER_URL']}/{api.repo}/blob/{git('rev-parse', 'HEAD')}/RELEASE.md"
    body = (
        f"{lifecycle}\n\n### Promotion\n\n"
        f"- Matching release candidate: `{selected['candidate']}`\n"
        f"- Approved source revision: `{sha}`\n"
        f"- Promotion run: {run_url}\n\n"
        f"[Verify this source release]({guide}#verify-a-source-release).\n\n{notes}\n"
    )
    # The pinned publication action truncates JavaScript strings at this size.
    # Count UTF-16 code units so astral characters cannot truncate provenance.
    if len(body.encode("utf-16-le")) // 2 > 124999:
        raise ValueError("release notes exceed the publication action's 124999-character limit")
    output = Path(output).resolve()
    output.write_text(body, encoding="utf-8")
    return {
        "body_path": str(output),
        "candidate": selected["candidate"],
        "tag_object": selected["tag_object"],
        "notes_sha256": digest(output),
    }


def write_manifest_signer(path, public_key):
    key = public_key.split()
    if len(key) < 2:
        raise ValueError("release signing requires a trusted SSH public key")
    path.write_text(f'{SIGNER} namespaces="{SIGNATURE_NAMESPACE}" {key[0]} {key[1]}\n')


def stable_tag_object(api, tag):
    obj = api.ref_object(f"tags/{tag}")
    if obj is None:
        return None
    if obj["type"] != "tag":
        raise ValueError("existing stable tag must be signed and annotated")
    return obj["sha"]


def verify_tag(tag, sha, oid, signers):
    tag_object = subprocess.run(
        ["git", "cat-file", "tag", oid], check=True, capture_output=True, timeout=COMMAND_TIMEOUT
    ).stdout
    expected_header = f"object {sha}\ntype commit\ntag {tag}\n".encode("ascii")
    if not tag_object.startswith(expected_header):
        raise ValueError("stable tag name or commit does not match the triggering push")
    git(
        "-c",
        "gpg.openpgp.program=false",
        "-c",
        "gpg.x509.program=false",
        "-c",
        f"gpg.ssh.allowedSignersFile={signers}",
        "verify-tag",
        "--",
        oid,
    )


def sign_manifest(assets):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        signers = root / "allowed_signers"
        write_manifest_signer(signers, os.environ["RELEASE_SIGNING_PUBLIC_KEY"])
        key = root / "release-key"
        key.touch(mode=0o600)
        key.write_text(os.environ["RELEASE_SIGNING_KEY"].strip() + "\n")
        with (assets / CHECKSUMS).open("rb") as manifest, (assets / SIGNATURE).open("wb") as signature:
            subprocess.run(
                ["ssh-keygen", "-Y", "sign", "-f", str(key), "-n", SIGNATURE_NAMESPACE],
                stdin=manifest,
                stdout=signature,
                check=True,
                timeout=COMMAND_TIMEOUT,
            )
        verify_manifest_signature(assets, signers)


def digest(path):
    with path.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def checksums(assets):
    return "".join(f"{digest(assets / name)}  {name}\n" for name in (ARCHIVE, SBOM, PROVENANCE))


def verify_manifest_signature(assets, signers):
    with (assets / CHECKSUMS).open("rb") as manifest:
        subprocess.run(
            [
                "ssh-keygen",
                "-Y",
                "verify",
                "-f",
                str(signers),
                "-I",
                SIGNER,
                "-n",
                SIGNATURE_NAMESPACE,
                "-s",
                str(assets / SIGNATURE),
            ],
            stdin=manifest,
            check=True,
            timeout=COMMAND_TIMEOUT,
        )


def release_asset_ids(api, release_id):
    assets = list(api.pages(f"/releases/{release_id}/assets"))
    ids = {asset["name"]: asset["id"] for asset in assets if asset["state"] == "uploaded"}
    if len(assets) != len(ASSETS) or ids.keys() != set(ASSETS):
        raise ValueError("release does not have the expected uploaded assets")
    return ids


def verified_release_body(release, tag, notes_sha256):
    if release.get("name") != f"Release {tag}" or release.get("prerelease") is not False:
        raise ValueError("release title or prerelease status differs from the prepared draft")
    body = release.get("body")
    if not isinstance(body, str) or hashlib.sha256(body.encode("utf-8")).hexdigest() != notes_sha256:
        raise ValueError("release notes differ from the prepared draft")
    return body


def publish(api, tag, verified_tag_object, release_id, manifest_sha256, notes_sha256):
    path = f"/releases/{release_id}"
    draft = api.request("GET", path)
    if draft.get("draft") is not True or draft.get("tag_name") != tag:
        raise ValueError("expected a draft release for the selected stable tag")
    body = verified_release_body(draft, tag, notes_sha256)
    ids = release_asset_ids(api, release_id)
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        signers = root / "allowed_signers"
        write_manifest_signer(signers, os.environ["RELEASE_SIGNING_PUBLIC_KEY"])
        for name, asset_id in ids.items():
            api.download_asset(asset_id, root / name)
        verify_manifest_signature(root, signers)
        manifest = (root / CHECKSUMS).read_text()
        if digest(root / CHECKSUMS) != manifest_sha256 or manifest != checksums(root):
            raise ValueError("uploaded assets differ from the signed release files")
    version, _ = parse_tag(tag)
    if not version.endswith(".0"):
        git("fetch", "--prune", "--no-tags", "origin", "+refs/tags/v*:refs/tags/v*", timeout=TRANSFER_TIMEOUT)
        validate_patch_base(api, version)
    if release_asset_ids(api, release_id) != ids:
        raise ValueError("release assets changed during verification")
    if stable_tag_object(api, tag) != verified_tag_object:
        raise ValueError(f"stable tag {tag} changed before publication")
    published = api.request(
        "PATCH",
        path,
        {
            "tag_name": tag,
            "name": f"Release {tag}",
            "body": body,
            "draft": False,
            "prerelease": False,
            "make_latest": "legacy",
        },
    )
    if published.get("draft") is not False:
        raise ValueError(f"GitHub did not confirm publication of release {release_id}")
    if published.get("tag_name") != tag:
        raise ValueError(f"published release {release_id} has tag {published.get('tag_name')!r}, expected {tag}")
    verified_release_body(published, tag, notes_sha256)
    if release_asset_ids(api, release_id) != ids:
        raise ValueError(f"published release {release_id} has different asset IDs than the verified draft")
    if stable_tag_object(api, tag) != verified_tag_object:
        raise ValueError(f"stable tag {tag} changed during publication of release {release_id}")


def source_assets(sha, tag, trivy, assets):
    """Inventory only the approved Git tree, independent of the working tree."""
    version, _ = parse_tag(tag)
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("SBOM generation requires the approved commit SHA")
    assets.mkdir(parents=True, exist_ok=True)
    archive = assets / ARCHIVE
    with archive.open("wb") as contents:
        subprocess.run(
            ["git", "archive", "--format=tar.gz", f"--prefix=remediation-orchestrator-{version}/", sha],
            stdout=contents,
            check=True,
            timeout=TRANSFER_TIMEOUT,
        )
    trivy = str(Path(trivy).resolve())
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        source = root / "remediation-orchestrator"
        source.mkdir()
        subprocess.run(
            ["tar", "-xf", str(archive), "--strip-components=1", "-C", str(source)],
            check=True,
            timeout=TRANSFER_TIMEOUT,
        )
        raw = root / "sbom.cdx.json"
        subprocess.run(
            [
                trivy,
                "fs",
                "--config",
                str(source / "tools/license_check/trivy.yaml"),
                "--skip-db-update",
                "--skip-java-db-update",
                "--offline-scan",
                "--include-dev-deps",
                "--format",
                "cyclonedx",
                "--output",
                str(raw),
                source.name,
            ],
            cwd=root,
            check=True,
            timeout=SBOM_TIMEOUT,
        )
        sbom = json.loads(raw.read_text())
        if sbom.get("bomFormat") != "CycloneDX" or not sbom.get("components"):
            raise ValueError("Trivy must produce a non-empty CycloneDX dependency inventory")
        component = sbom["metadata"]["component"]
        component.update({"type": "application", "name": "remediation-orchestrator", "version": version})
        component.setdefault("properties", []).append({"name": "nro:source:revision", "value": sha})
        (assets / SBOM).write_text(json.dumps(sbom, indent=2) + "\n")
    provenance = {
        "repository": os.environ["GITHUB_REPOSITORY"],
        "candidate": tag,
        "tag": "v" + version,
        "commit": sha,
        "workflow": os.environ["GITHUB_WORKFLOW_REF"],
        "workflow_commit": git("rev-parse", "HEAD"),
        "run_id": os.environ["GITHUB_RUN_ID"],
        "run_attempt": os.environ["GITHUB_RUN_ATTEMPT"],
        "sha256": {name: digest(assets / name) for name in (ARCHIVE, SBOM)},
    }
    (assets / PROVENANCE).write_text(json.dumps(provenance, indent=2) + "\n")
    (assets / CHECKSUMS).write_text(checksums(assets))
    return {}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["check", "candidate", "notes", "assets", "sign-assets", "publish"])
    args = parser.parse_args()
    if args.command == "candidate":
        # Old copies of release-candidate.yml skip candidate checks without a tag output.
        return
    api = None if args.command in {"assets", "sign-assets"} else GitHub()
    tag = os.environ.get("RELEASE_TAG", "")
    if args.command == "check":
        result = check_candidate(api, tag)
    elif args.command == "notes":
        result = release_notes(
            api, tag, os.environ["SOURCE_SHA"], os.environ["TAG_PUSHER_ID"], os.environ["NOTES_OUTPUT"]
        )
    elif args.command == "assets":
        result = source_assets(
            os.environ["SOURCE_SHA"],
            os.environ["RELEASE_CANDIDATE"],
            os.environ["TRIVY_PATH"],
            Path(os.environ["ASSET_DIR"]),
        )
    elif args.command == "sign-assets":
        assets = Path(os.environ["ASSET_DIR"])
        sign_manifest(assets)
        result = {"manifest_sha256": digest(assets / CHECKSUMS)}
    elif args.command == "publish":
        publish(
            api,
            tag,
            os.environ["VERIFIED_TAG_OBJECT"],
            int(os.environ["DRAFT_ID"]),
            os.environ["MANIFEST_SHA256"],
            os.environ["NOTES_SHA256"],
        )
        result = {}
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        for key, value in result.items():
            print(f"{key}={value}", file=output)


if __name__ == "__main__":
    main()
