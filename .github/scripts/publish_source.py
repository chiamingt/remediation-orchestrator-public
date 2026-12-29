#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only source selection for publishing one version of the images and charts."""

import os
import re
from pathlib import Path

from release import GitHub, git, parse_tag, previous_stable_tag, release_tags, signed_candidate_sha


def require_ancestor(api, base, tip):
    # A branch may have advanced since checkout. Compare immutable object IDs
    # on GitHub so a newer tip need not be available in the local clone.
    if not base or not tip:
        raise ValueError("missing required ref")
    if base != tip and api.request("GET", f"/compare/{base}...{tip}?per_page=1")["merge_base_commit"]["sha"] != base:
        raise ValueError("source outside expected release history")


def stable_release(api, tag):
    release = api.request("GET", "/releases/tags/" + tag)
    if release["tag_name"] != tag or release["draft"] or release["prerelease"]:
        raise ValueError("expected a published stable GitHub release")
    return api.ref("tags/" + tag)


def select(api, event, ref, workflow_sha, tag, sha):
    if ref != "refs/heads/main" or not re.fullmatch("[0-9a-f]{40}", sha):
        raise ValueError("publication requires main and an exact commit SHA")
    if event == "push":
        if tag or sha != workflow_sha:
            raise ValueError("a main push must build its own commit")
        require_ancestor(api, sha, api.ref("heads/main"))
        return f"0.0.0-main.g{sha}"
    if event != "workflow_dispatch":
        raise ValueError("unsupported publication event")

    version, rc = parse_tag(tag)
    if version == "0.0.0" or len(tag) > 129:
        raise ValueError("reserved version or invalid release tag")
    # Manual publication retries also need the release workflow's RC signature check.
    if rc is not None and signed_candidate_sha(api, tag) != sha:
        raise ValueError("candidate tag does not identify the requested SHA")
    if rc is None:
        if stable_release(api, tag) != sha:
            raise ValueError("stable tag changed")
        # Promotion shares a commit with an RC. Select the matching RC, even
        # if another candidate was cut afterward.
        matches = [
            number
            for name, base, number in release_tags()
            if base == version and number and git("rev-parse", f"refs/tags/{name}^{{commit}}") == sha
        ]
        if not matches or api.ref(f"tags/v{version}-rc.{max(matches)}") != sha:
            raise ValueError("stable tag must identify an existing candidate")
        rc = max(matches)

    branch = api.request("GET", "/branches/release%2F" + version)
    if not branch["protected"] or branch["name"] != "release/" + version:
        raise ValueError("expected a protected release branch")
    first = api.ref(f"tags/v{version}-rc.1")
    previous_tag = previous_stable_tag(version)
    if previous_tag is None:
        require_ancestor(api, first, api.ref("heads/main"))
    else:
        require_ancestor(api, api.ref("tags/" + previous_tag), first)
    require_ancestor(api, first, sha)
    require_ancestor(api, sha, branch["commit"]["sha"])
    if rc > 1:
        previous = api.ref(f"tags/v{version}-rc.{rc - 1}")
        require_ancestor(api, first, previous)
        require_ancestor(api, previous, sha)
    return tag[1:]


def require_flat_bundle(sha):
    # Detect pre-migration refs without evaluating candidate build code.
    # The build and the separate OCI verifier enforce the actual package contract.
    build = git("show", f"{sha}:BUILD.bazel")
    for target in ("flat_registry_bundle", "relay_agent_flat_registry_bundle"):
        if not re.search(r"(?m)^\s*name\s*=\s*[\"']" + target + r"[\"']\s*,", build):
            raise ValueError("source lacks publication bundles; backport packaging before cutting a new candidate")


def main():
    sha = os.environ["PUBLISH_SHA"]
    version = select(
        GitHub(),
        os.environ["GITHUB_EVENT_NAME"],
        os.environ["GITHUB_REF"],
        os.environ["GITHUB_SHA"],
        os.environ["PUBLISH_TAG"],
        sha,
    )
    if git("rev-parse", "--verify", f"{sha}^{{commit}}") != sha:
        raise ValueError("expected commit missing from checkout")
    require_flat_bundle(sha)
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"sha={sha}", file=output)
        print(f"version={version}", file=output)


if __name__ == "__main__":
    main()
