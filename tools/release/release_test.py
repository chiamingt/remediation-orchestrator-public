#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exercise release-note selection and publication retries against real Git trees."""

import importlib.util
import io
import json
import os
import shutil
import subprocess
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).absolute().parents[2]
SPEC = importlib.util.spec_from_file_location("release", ROOT / ".github/scripts/release.py")
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)


class LocalGitHub(release.GitHub):
    """Replace GitHub I/O with local refs; every mutation is recorded."""

    def __init__(self):
        self.repo = "example/remediation-orchestrator"
        self.releases = []
        self.requests = []
        self.uploads = {}
        self.account_signing_keys = {}
        self.verified_tags = set()

    def ssh_signing_keys(self, account_id):
        return self.account_signing_keys.get(account_id, [])

    def ref(self, name):
        result = subprocess.run(
            ["git", "rev-parse", "--verify", f"refs/{name}^{{commit}}"], text=True, capture_output=True
        )
        return result.stdout.strip() if result.returncode == 0 else None

    def ref_object(self, name):
        try:
            oid = release.git("show-ref", "--verify", "--hash", "refs/" + name)
        except subprocess.CalledProcessError:
            return None
        return {"sha": oid, "type": release.git("cat-file", "-t", oid)}

    def pages(self, path):
        if path == "/releases":
            return iter(self.releases)
        assert path == "/releases/1/assets"
        return ({"name": name, "id": index, "state": "uploaded"} for index, name in enumerate(self.uploads, start=1))

    def download_asset(self, asset_id, output):
        path = list(self.uploads.values())[asset_id - 1]
        shutil.copyfile(path, output)

    def request(self, method, path, payload=None, missing_ok=False):
        if method == "GET" and path.startswith("/git/tags/"):
            oid = path.removeprefix("/git/tags/")
            headers = release.git("cat-file", "tag", oid).splitlines()[:3]
            fields = dict(line.split(" ", 1) for line in headers)
            verified = oid in self.verified_tags
            return {
                "tag": fields["tag"],
                "object": {"sha": fields["object"], "type": fields["type"]},
                "verification": {"verified": verified, "reason": "valid" if verified else "unknown_key"},
            }
        if (method, path) == ("GET", "/releases/1"):
            return self.releases[0]
        self.requests.append((method, path, payload))
        if (method, path) == ("PATCH", "/releases/1"):
            self.releases[0] = {**payload, "immutable": False}
            return self.releases[0]
        if (method, path) == ("POST", "/git/refs"):
            release.git("update-ref", payload["ref"], payload["sha"], "0" * 40)
            return None
        if method == "POST" and path.startswith("/actions/workflows/") and path.endswith("/dispatches"):
            return None
        raise AssertionError(f"Unexpected request: {method} {path}")


class AssetDownloadTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name) / "asset"
        with patch.dict(
            os.environ,
            {
                "GITHUB_REPOSITORY": "example/remediation-orchestrator",
                "GITHUB_API_URL": "https://api.example.org",
                "GH_TOKEN": "test-token",
            },
        ):
            self.api = release.GitHub()

    def test_retry_replaces_an_incomplete_download(self):
        partial = io.BytesIO(b"incomplete")
        partial.headers = {"Content-Length": "20"}
        complete = io.BytesIO(b"complete")
        complete.headers = {"Content-Length": "8"}
        with (
            patch.object(release.urllib.request, "urlopen", side_effect=[partial, complete]) as download,
            patch.object(release.time, "sleep") as sleep,
        ):
            self.api.download_asset(1, self.output)
        self.assertEqual(download.call_count, 2)
        sleep.assert_called_once_with(1)
        self.assertEqual(self.output.read_bytes(), b"complete")

    def test_authorization_errors_are_not_retried(self):
        error = urllib.error.HTTPError("https://api.example.org", 403, "Forbidden", None, None)
        with patch.object(release.urllib.request, "urlopen", side_effect=error) as download:
            with self.assertRaises(urllib.error.HTTPError):
                self.api.download_asset(1, self.output)
        download.assert_called_once()

    def test_ssh_signing_keys_resolve_the_current_login_from_the_account_id(self):
        account = io.BytesIO(b'{"login":"renamed-maintainer"}')
        account.status = 200
        response = io.BytesIO(b'[{"key":"example public key"}]')
        response.status = 200
        with patch.object(release.urllib.request, "urlopen", side_effect=[account, response]) as fetch:
            self.assertEqual(self.api.ssh_signing_keys("1001"), ["example public key"])
        self.assertEqual(
            [call.args[0].full_url for call in fetch.call_args_list],
            [
                "https://api.example.org/user/1001",
                "https://api.example.org/users/renamed-maintainer/ssh_signing_keys?per_page=100&page=1",
            ],
        )


class ReleaseNotesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        cwd = Path.cwd()
        self.scratch = Path(directory.name)
        checkout = self.scratch / "checkout"
        checkout.mkdir()
        os.chdir(checkout)
        self.addCleanup(os.chdir, cwd)
        release.git("init", "-q", "-b", "main")
        release.git("config", "user.name", "Example Maintainer")
        release.git("config", "user.email", "maintainer@example.com")
        release.git("config", "commit.gpgsign", "false")
        release.git("config", "tag.gpgSign", "false")
        self.api = LocalGitHub()
        self.maintainer_key = self.signing_key("maintainer")
        maintainer_public_key = self.maintainer_key.with_suffix(".pub").read_text()
        self.tag_pusher_id = "1001"
        self.api.account_signing_keys[self.tag_pusher_id] = [maintainer_public_key]
        self.env = patch.dict(
            os.environ,
            {
                "GITHUB_SERVER_URL": "https://github.com",
                "GITHUB_RUN_ID": "123",
            },
        )
        self.env.start()
        self.addCleanup(self.env.stop)

    def commit(self, files):
        for name, content in files.items():
            path = Path(name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        release.git("add", ".")
        release.git("commit", "-q", "-m", "test: prepare example candidate")
        return release.git("rev-parse", "HEAD")

    def candidate(self, version="1.2.0", notes="## Changes\n\nReviewed example notes."):
        files = {"README.md": "Example source\n", "MODULES.md": "# Module catalog\n"}
        if notes is not None:
            files[f"release-notes/v{version}.md"] = notes
        sha = self.commit(files)
        release.git("branch", f"release/{version}")
        tag = f"v{version}-rc.1"
        self.verified_candidate(tag, sha)
        return tag, sha

    def body(self, tag, sha):
        result = release.release_notes(self.api, tag, sha, self.tag_pusher_id, "body.md")
        return Path(result["body_path"]).read_text()

    def signing_key(self, name):
        key = self.scratch / name
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
        return key

    def signed_tag(self, tag, sha, *, key=None):
        release.git(
            "-c",
            "gpg.format=ssh",
            "-c",
            f"user.signingkey={key or self.maintainer_key}",
            "tag",
            "-s",
            "-m",
            f"Release {tag}",
            tag,
            sha,
        )
        return tag

    def verified_candidate(self, tag, sha):
        self.signed_tag(tag, sha)
        self.api.verified_tags.add(release.git("rev-parse", f"refs/tags/{tag}"))

    def stable_release(self, *args, **kwargs):
        candidate, sha = self.candidate(*args, **kwargs)
        return self.signed_tag(candidate.removesuffix("-rc.1"), sha), sha

    def setup_signing(self):
        key = self.signing_key("artifact-signing")
        assets = self.scratch / "assets"
        assets.mkdir()
        for name in (release.ARCHIVE, release.SBOM, release.PROVENANCE):
            (assets / name).write_text(f"Fixture for {name}\n")
        (assets / release.CHECKSUMS).write_text(release.checksums(assets))
        env = patch.dict(
            os.environ,
            {
                "ASSET_DIR": str(assets),
                "RELEASE_SIGNING_KEY": key.read_text(),
                "RELEASE_SIGNING_PUBLIC_KEY": key.with_suffix(".pub").read_text(),
            },
        )
        env.start()
        self.addCleanup(env.stop)
        return assets

    def test_selected_version_and_approved_revision_ignore_newer_notes(self):
        tag, approved = self.stable_release()
        self.commit({"release-notes/v1.2.0.md": "NEWER NOTES", "release-notes/v1.3.0.md": "OTHER VERSION"})
        release.git("branch", "-f", "release/1.2.0", "HEAD")
        release.git("tag", "v1.2.0-rc.2")
        Path("release-notes/v1.2.0.md").write_text("UNCOMMITTED NOTES")
        body = self.body(tag, approved)
        self.assertIn("Reviewed example notes.", body)
        self.assertNotIn("NEWER", body)
        self.assertNotIn("UNCOMMITTED", body)
        self.assertNotIn("OTHER VERSION", body)
        self.assertIn(f"`{approved}`", body)
        self.assertIn(f"/blob/{approved}/MODULES.md", body)
        self.assertIn("Modules inherit Experimental unless they declare a lifecycle override.", body)
        self.assertEqual(self.api.requests, [])
        self.assertNotIn("first public release", body)

    def test_release_specific_context_comes_from_reviewed_notes(self):
        notes = "This is the first public release; numbering continues the earlier private release sequence."
        tag, sha = self.stable_release("0.12.0", notes)
        body = self.body(tag, sha)
        self.assertEqual(body.count(notes), 1)
        self.assertIn("Experimental and intended for evaluation", body)
        self.assertEqual(body.count("### Project lifecycle"), 1)
        self.assertEqual(body.count("### Promotion"), 1)
        self.assertEqual(self.api.requests, [])

    def test_missing_notes_fail_before_publication(self):
        tag, sha = self.stable_release(notes=None)
        with self.assertRaisesRegex(ValueError, "required in the approved candidate"):
            self.body(tag, sha)
        self.assertFalse(Path("body.md").exists())
        self.assertEqual(self.api.requests, [])

    def test_verified_first_candidate_creates_branch_and_starts_checks(self):
        tag, sha = self.candidate(notes=None)
        release.git("branch", "-D", "release/1.2.0")
        self.assertEqual(release.check_candidate(self.api, tag)["sha"], sha)
        self.assertEqual(self.api.ref("heads/release/1.2.0"), sha)
        branch, *checks, publication = self.api.requests
        self.assertEqual(branch, ("POST", "/git/refs", {"ref": "refs/heads/release/1.2.0", "sha": sha}))
        self.assertEqual(len(checks), 7)
        for method, path, payload in checks:
            self.assertEqual(method, "POST")
            self.assertTrue(path.endswith("/dispatches"))
            self.assertEqual(payload, {"ref": tag})
        self.assertEqual(
            publication,
            (
                "POST",
                "/actions/workflows/dsx-publish.yml/dispatches",
                {"ref": "main", "inputs": {"tag": tag, "sha": sha}},
            ),
        )
        self.assertIsNone(self.api.ref("tags/v1.2.0"))

    def test_unverified_candidate_stops_before_branch_creation_or_dispatch(self):
        tag, sha = self.candidate()
        release.git("branch", "-D", "release/1.2.0")
        release.git("tag", "-f", "-a", "--no-sign", "-m", tag, tag, sha)
        with self.assertRaisesRegex(ValueError, "could not verify the signature"):
            release.check_candidate(self.api, tag)
        release.git("tag", "-f", "--no-sign", tag, sha)
        with self.assertRaisesRegex(ValueError, "must be a signed annotated tag"):
            release.check_candidate(self.api, tag)
        self.assertIsNone(self.api.ref("heads/release/1.2.0"))
        self.assertEqual(self.api.requests, [])

    def test_signed_first_candidate_can_replace_unsigned_tag_before_branch_creation(self):
        sha = self.commit({"README.md": "Reviewed starting revision"})
        first = "v1.2.0-rc.1"
        release.git("tag", "--no-sign", first, sha)
        second = "v1.2.0-rc.2"
        self.verified_candidate(second, sha)

        with self.assertRaisesRegex(ValueError, "only v1.2.0-rc.1 can create release/1.2.0"):
            release.check_candidate(self.api, second)
        self.assertIsNone(self.api.ref("heads/release/1.2.0"))
        self.assertEqual(self.api.requests, [])

        self.commit({"README.md": "Main advanced after the candidate was selected"})
        release.git("tag", "-d", first)
        self.verified_candidate(first, sha)
        self.assertEqual(release.check_candidate(self.api, first)["sha"], sha)
        self.assertEqual(self.api.ref("heads/release/1.2.0"), sha)
        self.assertEqual(len(self.api.requests), 9)

    def test_legacy_candidate_skips_github_and_workflow_output(self):
        output = Path("github-output")
        output.touch()
        env = {
            "GITHUB_OUTPUT": str(output),
            "GH_TOKEN": "unused",
            "RELEASE_BRANCH": "release/1.2.0",
            "SOURCE_SHA": "0" * 40,
        }
        with (
            patch("sys.argv", ["release.py", "candidate"]),
            patch.dict(os.environ, env, clear=True),
            patch.object(release, "GitHub") as github,
        ):
            release.main()
        github.assert_not_called()
        self.assertEqual(output.read_text(), "")

    def test_candidate_checks_reject_invalid_notes_before_dispatch(self):
        tag, _ = self.candidate(notes=" \n\t")
        with self.assertRaisesRegex(ValueError, "must not be empty"):
            release.check_candidate(self.api, tag)
        self.assertEqual(self.api.requests, [])
        self.assertIsNone(self.api.ref("tags/v1.2.0"))

    def test_notes_added_during_stabilization_require_the_new_candidate(self):
        self.candidate(notes=None)
        approved = self.commit({"release-notes/v1.2.0.md": "Reviewed during stabilization."})
        release.git("branch", "-f", "release/1.2.0", approved)
        self.verified_candidate("v1.2.0-rc.2", approved)
        release.check_candidate(self.api, "v1.2.0-rc.2")
        tag = self.signed_tag("v1.2.0", approved)
        body = self.body(tag, approved)
        self.assertIn("Reviewed during stabilization.", body)
        self.assertIn("Matching release candidate: `v1.2.0-rc.2`", body)

    def test_empty_notes_fail_promotion(self):
        tag, sha = self.stable_release(notes=" \n\t")
        with self.assertRaisesRegex(ValueError, "must not be empty"):
            self.body(tag, sha)
        self.assertEqual(self.api.requests, [])

    def test_note_whitespace_is_preserved_in_loader_and_body(self):
        release.git("config", "core.autocrlf", "false")
        notes = "    example --command\r\n\r\nReviewed text with a hard break.  \r\n \t\r\n"
        tag, sha = self.stable_release(notes=notes)
        self.assertEqual(release.custom_notes("1.2.0", sha), notes)
        result = release.release_notes(self.api, tag, sha, self.tag_pusher_id, "body.md")
        body = Path(result["body_path"]).read_bytes()
        self.assertTrue(body.endswith(b"\n\n" + notes.encode("utf-8") + b"\n"))

    def test_unreadable_revision_fails(self):
        self.candidate(notes=None)
        with self.assertRaises(subprocess.CalledProcessError):
            release.custom_notes("1.2.0", "f" * 40)

    def test_symlink_is_rejected(self):
        self.commit({"README.md": "Example source"})
        Path("release-notes").mkdir()
        Path("release-notes/v1.2.0.md").symlink_to("../README.md")
        sha = self.commit({"marker": "Example"})
        with self.assertRaisesRegex(ValueError, "regular Markdown file"):
            release.custom_notes("1.2.0", sha)

    def test_markdown_examples_pass_through_with_promotion_provenance(self):
        notes = (
            "## Changes\n\nMarkdown examples:\n\n"
            "```markdown\n### Promotion\n```\n\n"
            "~~~markdown\nProject lifecycle\n-----------------\n~~~\n\n"
            "Upgrade notes\n-------------\n\nReviewed instructions."
        )
        tag, sha = self.stable_release(notes=notes)
        self.assertEqual(release.custom_notes("1.2.0", sha), notes)
        body = self.body(tag, sha)
        self.assertIn(f"### Promotion\n\n- Matching release candidate: `{tag}-rc.1`", body)
        self.assertIn(f"- Approved source revision: `{sha}`", body)
        self.assertIn(f"- Promotion run: https://github.com/{self.api.repo}/actions/runs/123", body)
        self.assertTrue(body.endswith(f"\n\n{notes}\n"))

    def test_unclosed_fence_cannot_hide_generated_provenance(self):
        tag, sha = self.stable_release(notes="## Changes\n\n```markdown\nExample with an unclosed fence.")
        body = self.body(tag, sha)
        fence = body.index("```markdown")
        self.assertLess(body.index("### Project lifecycle"), fence)
        self.assertLess(body.index("### Promotion"), fence)
        self.assertLess(body.index(f"`{sha}`"), fence)
        self.assertLess(body.index(f"https://github.com/{self.api.repo}/actions/runs/123"), fence)

    def test_oversized_body_fails_before_publication_including_utf16_characters(self):
        tag, sha = self.stable_release(notes="Example " + "\U0001f600" * 63000)
        with self.assertRaisesRegex(ValueError, "124999-character limit"):
            self.body(tag, sha)
        self.assertFalse(Path("body.md").exists())
        self.assertEqual(self.api.requests, [])

    def test_stable_tag_must_point_to_an_existing_candidate(self):
        self.candidate()
        newer = self.commit({"README.md": "Updated example source"})
        release.git("branch", "-f", "release/1.2.0", newer)
        tag = self.signed_tag("v1.2.0", newer)
        with self.assertRaisesRegex(ValueError, "must identify an existing release candidate"):
            self.body(tag, newer)
        self.assertEqual(self.api.requests, [])

    def test_stable_tag_requires_a_verified_candidate_at_the_same_commit_and_version(self):
        self.candidate()
        approved = self.commit({"README.md": "Updated example source"})
        release.git("branch", "-f", "release/1.2.0", approved)
        release.git("tag", "v1.2.0-rc.2", approved)
        self.signed_tag("v1.2.0-rc.3", approved)
        self.verified_candidate("v1.2.1-rc.1", approved)
        tag = self.signed_tag("v1.2.0", approved)

        with self.assertRaisesRegex(ValueError, "release candidate with a verified signature at the same commit"):
            self.body(tag, approved)
        self.assertFalse(Path("body.md").exists())
        self.assertEqual(self.api.requests, [])

        self.verified_candidate("v1.2.0-rc.4", approved)
        self.assertIn("Matching release candidate: `v1.2.0-rc.4`", self.body(tag, approved))

    def test_patch_must_descend_from_the_previous_stable_tag(self):
        previous = self.commit({"README.md": "Previous stable release"})
        release.git("tag", "v1.2.0", previous)
        release.git("checkout", "--orphan", "wrong-base")
        tag, sha = self.stable_release("1.2.1")
        with self.assertRaisesRegex(ValueError, "descend from the previous stable tag v1\\.2\\.0"):
            self.body(tag, sha)
        self.assertEqual(self.api.requests, [])

    def test_patch_uses_latest_lower_stable_tag_without_a_github_release(self):
        older = self.commit({"README.md": "Older stable release"})
        release.git("tag", "v1.2.0", older)
        release.git("tag", "v1.2.3-rc.1", older)
        release.git("tag", "v1.2.5", older)
        release.git("checkout", "--orphan", "patch-base")
        previous = self.commit({"README.md": "Previous stable tag"})
        release.git("tag", "v1.2.2", previous)
        tag, sha = self.stable_release("1.2.4")
        self.assertIn("Matching release candidate: `v1.2.4-rc.1`", self.body(tag, sha))

    def test_retry_reuses_stable_tag_and_replaces_body_without_duplicates(self):
        tag, sha = self.stable_release()
        original = self.body(tag, sha)
        oid = release.stable_tag_object(self.api, tag)
        self.api.releases.append({"tag_name": tag, "draft": True, "prerelease": False})
        Path("body.md").write_text("Partial draft body")
        retry = self.body(tag, sha)
        self.assertEqual(retry, original)
        self.assertEqual(self.api.ref("tags/" + tag), sha)
        self.assertEqual(release.stable_tag_object(self.api, tag), oid)
        self.api.releases[0]["draft"] = False
        with self.assertRaisesRegex(ValueError, "already been published"):
            self.body(tag, sha)
        self.assertEqual(self.api.requests, [])

    def test_unsigned_stable_tag_cannot_be_reused_for_the_approved_commit(self):
        _, approved = self.candidate()
        release.git("tag", "v1.2.0", approved)
        with self.assertRaisesRegex(ValueError, "signed and annotated"):
            self.body("v1.2.0", approved)
        self.assertEqual(self.api.ref("tags/v1.2.0"), approved)

    def test_artifact_signing_key_cannot_authorize_a_stable_tag(self):
        _, sha = self.candidate()
        self.setup_signing()
        tag = self.signed_tag("v1.2.0", sha, key=self.scratch / "artifact-signing")
        with self.assertRaises(subprocess.CalledProcessError):
            self.body(tag, sha)

    def test_stable_tag_must_match_the_pushers_registered_signing_keys(self):
        tag, sha = self.stable_release()
        other_key = self.signing_key("other-maintainer").with_suffix(".pub").read_text()
        self.api.account_signing_keys["1002"] = [other_key]
        with self.assertRaises(subprocess.CalledProcessError):
            release.select_release(self.api, tag, sha, "1002")
        with self.assertRaisesRegex(ValueError, "has no registered SSH signing keys"):
            release.select_release(self.api, tag, sha, "1003")
        self.assertEqual(self.api.requests, [])

    def test_stable_tag_accepts_a_non_utf8_annotation(self):
        candidate, sha = self.candidate()
        tag = candidate.removesuffix("-rc.1")
        annotation = self.scratch / "tag-message"
        annotation.write_bytes(b"Approved r\xe9vision\n")
        release.git(
            "-c",
            "gpg.format=ssh",
            "-c",
            f"user.signingkey={self.maintainer_key}",
            "tag",
            "-s",
            "-F",
            str(annotation),
            tag,
            sha,
        )
        self.assertIn(f"Matching release candidate: `{candidate}`", self.body(tag, sha))

    def test_selection_requires_the_exact_commit_from_the_tag_push(self):
        tag, sha = self.stable_release()
        with self.assertRaisesRegex(ValueError, "full commit SHA"):
            release.select_release(self.api, tag, sha[:12], self.tag_pusher_id)
        with self.assertRaisesRegex(ValueError, "does not match the triggering push"):
            release.select_release(self.api, tag, "0" * 40, self.tag_pusher_id)
        self.assertEqual(release.select_release(self.api, tag, sha, self.tag_pusher_id)["sha"], sha)

    def test_only_the_verified_draft_is_published(self):
        tag, sha = self.stable_release()
        notes = self.body(tag, sha)
        oid = release.stable_tag_object(self.api, tag)
        assets = self.setup_signing()
        release.sign_manifest(assets)
        draft = {"tag_name": tag, "name": f"Release {tag}", "draft": True, "prerelease": False, "body": notes}
        self.api.releases.append(draft)
        self.api.uploads = {name: assets / name for name in release.ASSETS}
        manifest_sha256 = release.digest(assets / release.CHECKSUMS)
        notes_sha256 = release.digest(Path("body.md"))
        publish_args = (self.api, tag, oid, 1, manifest_sha256, notes_sha256)
        for field, replacement, expected_error in (
            ("body", "edited during review", "release notes differ"),
            ("name", "edited title", "release title or prerelease status differs"),
            ("prerelease", True, "release title or prerelease status differs"),
        ):
            with self.subTest(field=field), patch.dict(draft, {field: replacement}):
                with self.assertRaisesRegex(ValueError, expected_error):
                    release.publish(*publish_args)
                self.assertEqual(self.api.requests, [])

        replacement = self.scratch / "replacement"
        shutil.copytree(assets, replacement)
        (replacement / release.PROVENANCE).write_text("A different set of signed assets\n")
        (replacement / release.CHECKSUMS).write_text(release.checksums(replacement))
        release.sign_manifest(replacement)
        with patch.dict(self.api.uploads, {name: replacement / name for name in release.ASSETS}):
            with self.assertRaisesRegex(ValueError, "uploaded assets differ from the signed release files"):
                release.publish(*publish_args)
            self.assertEqual(self.api.requests, [])

        altered = Path("altered")
        altered.write_text("Altered upload\n")
        for name, error in (
            (release.PROVENANCE, ValueError),
            (release.SIGNATURE, subprocess.CalledProcessError),
        ):
            with self.subTest(asset=name):
                self.api.uploads[name] = altered
                with self.assertRaises(error):
                    release.publish(*publish_args)
                self.assertEqual(self.api.requests, [])
                self.api.uploads[name] = assets / name
        signature = self.api.uploads.pop(release.SIGNATURE)
        with self.assertRaisesRegex(ValueError, "expected uploaded assets"):
            release.publish(*publish_args)
        self.api.uploads[release.SIGNATURE] = signature
        with self.assertRaisesRegex(ValueError, "stable tag v1.2.0 changed before publication"):
            release.publish(self.api, tag, "0" * 40, 1, manifest_sha256, notes_sha256)
        self.assertEqual(self.api.requests, [])
        release.publish(*publish_args)
        self.assertEqual(
            self.api.requests,
            [
                (
                    "PATCH",
                    "/releases/1",
                    {
                        "tag_name": "v1.2.0",
                        "name": "Release v1.2.0",
                        "body": notes,
                        "draft": False,
                        "prerelease": False,
                        "make_latest": "legacy",
                    },
                )
            ],
        )

    def test_publish_rechecks_the_patch_base_against_a_late_stable_tag(self):
        base = self.commit({"README.md": "Previous stable release"})
        release.git("tag", "v1.2.0", base)
        release.git("switch", "-c", "other-patch", base)
        divergent = self.commit({"README.md": "Fix missing from the candidate"})
        release.git("switch", "main")
        included = self.commit({"README.md": "Fix included in the candidate"})
        tag, sha = self.stable_release("1.2.3")
        notes = self.body(tag, sha)
        oid = release.stable_tag_object(self.api, tag)
        assets = self.setup_signing()
        release.sign_manifest(assets)
        self.api.releases.append(
            {
                "tag_name": tag,
                "name": f"Release {tag}",
                "draft": True,
                "prerelease": False,
                "body": notes,
            }
        )
        self.api.uploads = {name: assets / name for name in release.ASSETS}
        publish_args = (
            self.api,
            tag,
            oid,
            1,
            release.digest(assets / release.CHECKSUMS),
            release.digest(Path("body.md")),
        )

        remote = self.scratch / "origin.git"
        release.git("clone", "--bare", ".", str(remote))
        release.git("remote", "add", "origin", str(remote))
        release.git("--git-dir", str(remote), "update-ref", "refs/tags/v1.2.2", divergent)
        self.assertIsNone(self.api.ref("tags/v1.2.2"))
        with self.assertRaisesRegex(ValueError, r"descend from the previous stable tag v1\.2\.2"):
            release.publish(*publish_args)
        self.assertEqual(self.api.requests, [])
        self.assertTrue(self.api.releases[0]["draft"])

        release.git("--git-dir", str(remote), "update-ref", "refs/tags/v1.2.2", included)
        release.publish(*publish_args)
        self.assertFalse(self.api.releases[0]["draft"])

    def test_publish_rejects_a_response_without_draft_state(self):
        with patch.object(self.api, "request", return_value={"tag_name": "v1.2.0"}) as request:
            with self.assertRaisesRegex(ValueError, "expected a draft release"):
                release.publish(self.api, "v1.2.0", "0" * 40, 1, "0" * 64, "0" * 64)
        request.assert_called_once_with("GET", "/releases/1")

    def test_provenance_and_sbom_describe_archived_candidate(self):
        tag, sha = self.candidate()
        self.commit({"README.md": "Newer source\n"})
        assets = Path("assets").resolve()
        trivy = Path("trivy").resolve()
        trivy.write_text(
            "#!/bin/sh\n"
            "test \"$(cat remediation-orchestrator/README.md)\" = 'Example source' || exit 1\n"
            "while [ \"$1\" != '--output' ]; do shift; done\n"
            'printf \'%s\\n\' \'{"bomFormat":"CycloneDX","components":[{}],'
            '"metadata":{"component":{}}}\' > "$2"\n'
        )
        trivy.chmod(0o755)
        with patch.dict(
            os.environ,
            {
                "GITHUB_REPOSITORY": self.api.repo,
                "GITHUB_WORKFLOW_REF": "example/remediation-orchestrator/.github/workflows/release.yml@refs/heads/main",
                "GITHUB_RUN_ATTEMPT": "1",
            },
        ):
            release.source_assets(sha, tag, trivy, assets)
        provenance = json.loads((assets / release.PROVENANCE).read_text())
        self.assertEqual(provenance["commit"], sha)
        self.assertEqual(provenance["candidate"], tag)
        for name in (release.ARCHIVE, release.SBOM):
            self.assertEqual(provenance["sha256"][name], release.digest(assets / name))
        sbom = json.loads((assets / release.SBOM).read_text())
        self.assertIn({"name": "nro:source:revision", "value": sha}, sbom["metadata"]["component"]["properties"])

    def test_old_tag_retry_links_to_trusted_catalog_without_changing_reviewed_notes(self):
        tag, _ = self.candidate()
        release.git("rm", "MODULES.md")
        approved = self.commit({"README.md": "Older source without a catalog"})
        release.git("branch", "-f", "release/1.2.0", approved)
        release.git("tag", "-d", tag)
        self.verified_candidate(tag, approved)
        stable = self.signed_tag("v1.2.0", approved)
        with self.assertRaisesRegex(ValueError, "regular MODULES.md"):
            self.body(stable, approved)
        self.assertFalse(Path("body.md").exists())
        self.api.releases.append({"tag_name": stable, "draft": True})
        helper = self.commit({"MODULES.md": "# Current catalog", "release-notes/v1.2.0.md": "NEWER NOTES"})
        body = self.body(stable, approved)
        self.assertIn(f"/blob/{helper}/MODULES.md", body)
        self.assertIn("Reviewed example notes.", body)
        self.assertNotIn("NEWER NOTES", body)
        self.assertEqual(self.api.requests, [])

    def test_workflow_uploads_to_a_draft_before_verification_and_publication(self):
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        trigger = (ROOT / ".github/workflows/stable-release-tag.yml").read_text()
        prepare, publish = workflow.split("\n  publish:\n")
        publish, registry = publish.split("\n  publish-registry:\n")
        self.assertIn("needs: publish", registry)
        self.assertIn("github.event.workflow_run.head_branch != 'v0.0.0'", registry)
        self.assertIn("TAG: ${{ github.event.workflow_run.head_branch }}", registry)
        self.assertIn("SHA: ${{ github.event.workflow_run.head_sha }}", registry)
        self.assertIn("gh workflow run dsx-publish.yml", registry)
        positions = [
            workflow.index(text)
            for text in (
                "release.py notes",
                "release.py assets",
                "release.py sign-assets",
                "uses: softprops/action-gh-release@",
                "release.py publish",
            )
        ]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("body_path: ${{ steps.notes.outputs.body_path }}", workflow)
        self.assertIn("append_body: false", workflow)
        self.assertIn("generate_release_notes: false", workflow)
        self.assertIn("draft: true", workflow)
        self.assertIn("environment: release-signing", prepare)
        self.assertIn("needs: prepare", publish)
        self.assertIn("environment: release-publish", publish)
        self.assertIn("DRAFT_ID: ${{ needs.prepare.outputs.draft_id }}", publish)
        self.assertIn("NOTES_SHA256: ${{ needs.prepare.outputs.notes_sha256 }}", publish)
        self.assertIn("MANIFEST_SHA256: ${{ needs.prepare.outputs.manifest_sha256 }}", publish)
        self.assertNotIn("RELEASE_SIGNING_KEY:", publish)
        self.assertNotIn("release.py publish", prepare)
        self.assertIn("fail_on_unmatched_files: true", workflow)
        self.assertIn("name: Stable release tag", trigger)
        self.assertIn('tags: ["v[0-9]+.[0-9]+.[0-9]+"]', trigger)
        self.assertIn("permissions: {}", trigger)
        self.assertNotIn("secrets.", trigger)
        self.assertIn('workflows: ["Stable release tag"]', workflow)
        self.assertIn("github.event.workflow_run.path == '.github/workflows/stable-release-tag.yml'", workflow)
        self.assertIn("TAG_PUSHER_ID: ${{ github.event.workflow_run.actor.id }}", prepare)
        self.assertIn("ref: ${{ github.workflow_sha }}", workflow)
        self.assertNotIn("RELEASE_TOKEN", workflow)


if __name__ == "__main__":
    unittest.main()
