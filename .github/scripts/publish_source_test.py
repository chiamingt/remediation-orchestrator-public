# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Offline tests of release dispatch and the main-only publishing boundary."""

import unittest
from unittest.mock import Mock, patch

import publish_source
import release

MAIN = "refs/heads/main"
FIRST = "1" * 40
BACKPORT = "2" * 40
HEAD = "3" * 40
OTHER = "4" * 40


class SourceTest(unittest.TestCase):
    def setUp(self):
        self.refs = {
            "heads/main": HEAD,
            "tags/v0.0.0-rc.1": FIRST,
            "tags/v1.2.0-rc.1": FIRST,
            "tags/v1.2.0-rc.2": BACKPORT,
            "tags/v1.2.0": BACKPORT,
        }
        self.history = {(FIRST, HEAD), (FIRST, BACKPORT)}
        self.branch = {"protected": True, "name": "release/1.2.0", "commit": {"sha": BACKPORT}}
        self.release = {"draft": False, "prerelease": False, "tag_name": "v1.2.0"}
        self.api = Mock(spec=release.GitHub)
        self.api.ref.side_effect = self.refs.get
        self.verified = True
        self.api.ref_object.side_effect = lambda name: {"type": "tag", "sha": name} if name in self.refs else None
        self.api.request.side_effect = self.read

    def read(self, method, path):
        self.assertEqual(method, "GET")
        if path.startswith("/git/tags/"):
            name = path.removeprefix("/git/tags/")
            return {
                "tag": name.removeprefix("tags/"),
                "object": {"type": "commit", "sha": self.refs[name]},
                "verification": {"verified": self.verified},
            }
        if path == "/branches/" + self.branch["name"].replace("/", "%2F"):
            return self.branch
        if path == "/releases/tags/" + self.release["tag_name"]:
            return self.release
        if path.startswith("/compare/"):
            base, tip = path.split("?")[0].removeprefix("/compare/").split("...")
            return {"merge_base_commit": {"sha": base if (base, tip) in self.history else "f" * 40}}
        self.fail(path)

    def dispatch(self, tag="v1.2.0-rc.2", sha=BACKPORT):
        return publish_source.select(self.api, "workflow_dispatch", MAIN, HEAD, tag, sha)

    def test_main_push_stays_bound_to_event_even_after_main_advances_and_rc_is_cut(self):
        version = publish_source.select(self.api, "push", MAIN, FIRST, "", FIRST)
        self.assertEqual(version, f"0.0.0-main.g{FIRST}")

    def test_legacy_ref_rejected_before_environment(self):
        with patch.object(publish_source, "git") as git:
            git.return_value = '    name = "charts_with_image_bundle",'
            with self.assertRaisesRegex(ValueError, "backport packaging"):
                publish_source.require_flat_bundle(BACKPORT)
            git.assert_called_once_with("show", f"{BACKPORT}:BUILD.bazel")
            git.return_value = '    name = "flat_registry_bundle",'
            with self.assertRaisesRegex(ValueError, "backport packaging"):
                publish_source.require_flat_bundle(BACKPORT)
            git.return_value += '\n    name = "relay_agent_flat_registry_bundle",'
            publish_source.require_flat_bundle(BACKPORT)

    def test_invalid_events_and_inputs(self):
        for args in (
            ("pull_request", MAIN, HEAD, "", HEAD),
            ("push", "refs/heads/other", HEAD, "", HEAD),
            ("push", MAIN, HEAD, "", FIRST),
            ("push", MAIN, HEAD, "v1.2.0", HEAD),
            ("workflow_dispatch", "refs/tags/main", HEAD, "v1.2.0-rc.2", BACKPORT),
            ("workflow_dispatch", MAIN, HEAD, "v0.0.0-rc.1", FIRST),
            ("workflow_dispatch", MAIN, HEAD, "v1.2.0-rc.2", FIRST),
            ("workflow_dispatch", MAIN, HEAD, "v1.2.0-rc.2", "123"),
            ("workflow_dispatch", MAIN, HEAD, "v1.2.0-rc.2\nother=1", BACKPORT),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                publish_source.select(self.api, *args)

    def test_first_candidate_and_backport(self):
        self.assertEqual(self.dispatch("v1.2.0-rc.1", FIRST), "1.2.0-rc.1")
        self.assertEqual(self.dispatch(), "1.2.0-rc.2")

    def test_candidate_dispatch_requires_a_verified_tag(self):
        self.verified = False
        with self.assertRaisesRegex(ValueError, "could not verify the signature"):
            self.dispatch()
        self.api.ref_object.side_effect = None
        self.api.ref_object.return_value = {"type": "commit", "sha": BACKPORT}
        with self.assertRaisesRegex(ValueError, "must be a signed annotated tag"):
            self.dispatch()

    def test_missing_or_divergent_history_and_unprotected_branch(self):
        self.refs["tags/v1.2.0-rc.4"] = BACKPORT
        with self.assertRaises(ValueError):
            self.dispatch("v1.2.0-rc.4")
        for edge in list(self.history):
            self.history.remove(edge)
            with self.assertRaises(ValueError):
                self.dispatch()
            self.history.add(edge)
        self.branch["protected"] = False
        with self.assertRaises(ValueError):
            self.dispatch()
        self.branch["protected"] = True
        self.branch["commit"]["sha"] = OTHER
        with self.assertRaises(ValueError):
            self.dispatch()

    def test_maintenance_candidate_descends_from_previous_stable(self):
        self.branch.update(name="release/1.2.1", commit={"sha": OTHER})
        self.refs["tags/v1.2.1-rc.1"] = OTHER
        with patch.object(release, "release_tags", return_value=[("v1.2.0", "1.2.0", None)]):
            with self.assertRaises(ValueError):
                self.dispatch("v1.2.1-rc.1", OTHER)
            self.history.add((BACKPORT, OTHER))
            self.assertEqual(self.dispatch("v1.2.1-rc.1", OTHER), "1.2.1-rc.1")

    def test_skipped_patch_uses_latest_lower_stable_tag_without_a_release(self):
        self.branch.update(name="release/1.2.4", commit={"sha": OTHER})
        self.release["tag_name"] = "v1.2.4"
        self.refs.update({"tags/v1.2.2": FIRST, "tags/v1.2.4-rc.1": OTHER, "tags/v1.2.4": OTHER})
        self.history.add((FIRST, OTHER))
        tags = [
            ("v1.2.0", "1.2.0", None),
            ("v1.2.2", "1.2.2", None),
            ("v1.2.3-rc.1", "1.2.3", 1),
            ("v1.2.4-rc.1", "1.2.4", 1),
            ("v1.2.4", "1.2.4", None),
        ]
        with (
            patch.object(release, "release_tags", return_value=tags),
            patch.object(publish_source, "release_tags", return_value=tags),
            patch.object(publish_source, "git", return_value=OTHER),
        ):
            for tag in ("v1.2.4-rc.1", "v1.2.4"):
                with self.subTest(tag=tag):
                    self.assertEqual(self.dispatch(tag, OTHER), tag[1:])

    def test_promotion_requires_published_release_and_matching_candidate(self):
        for key in ("draft", "prerelease"):
            with patch.dict(self.release, {key: True}), self.assertRaises(ValueError):
                self.dispatch("v1.2.0")
        with patch.object(publish_source, "release_tags", return_value=[]), self.assertRaises(ValueError):
            self.dispatch("v1.2.0")
        tags = [("v1.2.0-rc.2", "1.2.0", 2)]
        with (
            patch.object(publish_source, "release_tags", return_value=tags),
            patch.object(publish_source, "git", return_value=BACKPORT),
        ):
            self.assertEqual(self.dispatch("v1.2.0"), "1.2.0")
            self.refs["tags/v1.2.0-rc.2"] = OTHER
            with self.assertRaises(ValueError):
                self.dispatch("v1.2.0")

    def test_release_and_backport_checks_dispatch_on_main_with_resolved_sha(self):
        for version, number, sha in (("1.2.0", 1, FIRST), ("1.2.0", 2, BACKPORT), ("0.0.0", 1, FIRST)):
            tag = f"v{version}-rc.{number}"
            api = Mock(spec=release.GitHub)
            api.ref.side_effect = {**self.refs, "tags/v1.2.0": None}.get
            with (
                patch.object(release, "prepare", return_value={"sha": sha}),
                patch.object(release, "ancestor", return_value=True),
                patch.object(release, "custom_notes"),
            ):
                release.check_candidate(api, tag)
            dispatches = [c.args for c in api.request.call_args_list if "dsx-publish.yml" in c.args[1]]
            expected = (
                "POST",
                "/actions/workflows/dsx-publish.yml/dispatches",
                {"ref": "main", "inputs": {"tag": tag, "sha": sha}},
            )
            self.assertEqual(dispatches, [] if version == "0.0.0" else [expected])


if __name__ == "__main__":
    unittest.main()
