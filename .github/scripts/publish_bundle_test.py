# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Publication checks with real OCI graphs and an in-memory ORAS stand-in."""

import io
import json
import os
import re
import stat
import sys
import tarfile
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import publish_bundle as pb
from publish_bundle import oci, publish

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "helm/bazel/tests"))
import image_fixture
from registry import Registry

SHA = "1a" * 20
VERSION = "1.2.0-rc.1"
REGISTRY = "nvcr.io/example/private"
KEY = "test-key"


class BundleTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.bundle = self.root / "output/server"
        self.agent_bundle = self.root / "output/agent"
        self.args = SimpleNamespace(
            bundle=self.bundle, agent_bundle=self.agent_bundle, sha=SHA, version=VERSION, yq="yq", oras="oras"
        )
        self.registry = {}
        self.log = io.StringIO()
        self.copies = []
        self.fail_copy = None
        self.missing_manifest = None
        self.resolves = []
        self.authenticated = False

    def build_one(
        self,
        bundle,
        names,
        *,
        arches=("amd64", "arm64"),
        pin=None,
        alias=None,
        revision=SHA,
        version=VERSION,
        app_version=None,
        config_arch=None,
        entrypoints=None,
        role="server",
        tag="",
    ):
        work = self.root / role
        image = oci.Layout(work / "image")
        manifests = []
        for arch in arches:
            child, manifest = image_fixture.image(image.blobs, arch)
            config = json.loads((image.blobs / oci.hex_of(manifest["config"]["digest"])).read_bytes())
            default = ["/bin/agent" if role == "agent" else "/bin/maestro"]
            entrypoint = (entrypoints or {}).get(arch, default)
            config["config"] = {} if entrypoint is None else {"Entrypoint": entrypoint}
            if config_arch:
                config["architecture"] = config_arch
            manifest["config"] = image.add_bytes("application/vnd.oci.image.config.v1+json", oci.encode(config))
            child = image.add_bytes(oci.MANIFEST, oci.encode(manifest)) | {"platform": child["platform"]}
            manifests.append(child)
        index = image.add_bytes(
            oci.INDEX, oci.encode({"schemaVersion": 2, "mediaType": oci.INDEX, "manifests": manifests})
        )
        image.finish(index, work / "image.digest")
        charts = []
        for name in sorted(names):
            metadata = {
                "name": name,
                "version": version,
                "appVersion": app_version or version,
                "annotations": {pb.REVISION: revision},
            }
            values = {"image": {"tag": tag, "digest": pin or index["digest"]}}
            files = [("Chart.yaml", metadata), ("values.yaml", values)]
            if alias:
                files.append((alias, {}))
            archive = work / "chart.tgz"
            with tarfile.open(archive, "w:gz") as tar:
                for path, content in files:
                    entry = tarfile.TarInfo(name + "/" + path)
                    data = oci.encode(content)
                    entry.size = len(data)
                    tar.addfile(entry, io.BytesIO(data))
            config_path = work / "metadata.json"
            config_path.write_bytes(oci.encode(metadata))
            layout, digest = work / name, work / (name + ".digest")
            oci.chart(SimpleNamespace(archive=archive, metadata=config_path, layout=layout, digest=digest))
            charts.append((layout, digest))
        parameters = work / "parameters.json"
        parameters.write_bytes(
            oci.encode(
                {
                    "charts": sorted(names),
                    "subject": "bundle",
                    "image": {"name": role, "acquisition": "local-build-target"},
                }
            )
        )
        oci.bundle(
            SimpleNamespace(
                provenance_parameters=parameters,
                chart=charts,
                image=image.root,
                layout=bundle,
                digest=bundle.with_suffix(".digest"),
                provenance=bundle.with_suffix(".provenance.json"),
            )
        )
        return index["digest"]

    def build(self, *, agent=None, server=None):
        self.server_digest = self.build_one(self.bundle, pb.CHARTS, **(server or {}))
        self.agent_digest = self.build_one(self.agent_bundle, pb.AGENT_CHARTS, role="agent", **(agent or {}))
        self.assertNotEqual(self.server_digest, self.agent_digest)

    def destinations(self):
        return [
            f"{REGISTRY}/{name}:{VERSION}"
            for name in (
                "remediation-orchestrator-image",
                "remediation-orchestrator",
                "remediation-orchestrator-bootstrap",
                "remediation-orchestrator-relay-agent",
                "maestro-relay-agent",
            )
        ]

    def invoke(self, registry=REGISTRY):
        def yaml_to_json(command, **kwargs):
            self.assertEqual(command[0], "yq")
            self.assertEqual(kwargs["env"], {})
            self.assertNotIn("NGC_API_KEY", os.environ)
            self.assertNotIn("NVCR_REGISTRY", os.environ)
            return SimpleNamespace(stdout=kwargs["input"])

        def resolve(reference):
            self.resolves.append(reference)
            return self.registry.get(reference)

        def copy(layout, digest, reference):
            self.assertNotIn("NGC_API_KEY", os.environ)
            self.assertNotIn("NVCR_REGISTRY", os.environ)
            self.assertTrue(set(self.destinations()).issubset(self.resolves))
            self.copies.append(reference)
            if reference == self.fail_copy:
                raise publish.Refused(REGISTRY + " " + KEY)
            self.registry[reference] = digest

        def fetch(reference):
            if self.missing_manifest and self.missing_manifest in reference:
                raise publish.Refused(REGISTRY + " " + KEY)
            for bundle in (self.bundle, self.agent_bundle):
                path = bundle / "blobs/sha256" / oci.hex_of(reference.split("@")[1])
                if path.exists():
                    return path.read_bytes()
            self.fail("missing fixture manifest")

        def client(path, plain_http, config):
            self.authenticated = True
            self.assertEqual(path, self.args.oras)
            self.assertFalse(plain_http)
            config = Path(config)
            self.assertEqual(stat.S_IMODE(config.stat().st_mode), 0o600)
            self.assertIn("nvcr.io", json.loads(config.read_bytes())["auths"])
            return SimpleNamespace(resolve=resolve, copy=copy, fetch_manifest=fetch)

        with (
            patch.dict(os.environ, NGC_API_KEY=KEY, NVCR_REGISTRY=registry),
            patch.object(pb.subprocess, "run", side_effect=yaml_to_json),
            patch.object(publish, "Oras", side_effect=client),
            redirect_stdout(self.log),
        ):
            pb.run(self.args)

    def test_registry_errors_report_only_safe_context(self):
        self.build()
        ref = f"{REGISTRY}/timeout/denied/unauthorized:401"
        head = f'oras resolve {ref} failed: Error response from registry: HEAD "https://{ref}"'
        for problem, reason in (
            (publish.Refused(f"{head}: response status code 401: Unauthorized"), "HTTP 401 Unauthorized"),
            (publish.Refused(f"{head}: response status code 403: Forbidden"), "HTTP 403 Forbidden"),
            (publish.Refused(f"{head}: response status code 409: Conflict"), "HTTP 409 Conflict"),
            (publish.Refused(f"{head}: response status code 429: {KEY}"), "HTTP 429 Too Many Requests"),
            (publish.Refused(f"{head}: response status code 500: denied"), "HTTP 500 Internal Server Error"),
            (publish.Refused(f"{head}: response status code 504: Gateway Timeout"), "HTTP 504 Gateway Timeout"),
            (publish.Refused(f"{head}: response status code 599: {KEY}"), "registry operation failed"),
            (publish.Refused(f"oras resolve {ref} failed: unknown {KEY}"), "registry operation failed"),
            (PermissionError(f"Permission denied: {KEY}"), "local permission denied"),
            (FileNotFoundError(f"missing {KEY}"), "local file or executable missing"),
            (OSError(f"unavailable: {KEY}"), "local OS error"),
        ):
            with self.subTest(reason=reason):
                with patch.object(publish, "preflight", side_effect=problem), self.assertRaises(SystemExit) as error:
                    self.invoke()
                self.assertEqual(
                    str(error.exception), f"Publication failed during preflight for server image: {reason}."
                )
                self.assertFalse(self.copies)

    def test_oras_errors_use_only_the_reported_status_or_code(self):
        ref = f"{REGISTRY}/denied:timeout"
        resolve = f"oras resolve {ref} failed: Error response from registry: "
        copy = f'oras cp to {ref} failed: Error from destination registry for "{ref}": '
        fetch = f"oras manifest fetch {ref} failed: Error response from registry: "
        transport = f'oras resolve {ref} failed: Error: failed to resolve digest: Head "https://{ref}": '
        for message, expected in (
            (
                resolve + f'GET "https://example.org/token?scope={KEY}": response status code 403: Forbidden',
                "HTTP 403 Forbidden",
            ),
            (copy + "unauthorized: access to the requested resource is denied", "registry reported UNAUTHORIZED"),
            (copy + "insufficient_scope: authorization failed", "registry reported INSUFFICIENT_SCOPE"),
            (copy + "manifest invalid: tag already exists", "registry reported MANIFEST_INVALID"),
            (fetch + "denied: denied: /private/path", "registry reported DENIED"),
            (fetch + "forbidden: forbidden", "registry reported FORBIDDEN"),
            (fetch + "unknown: response status code 403: Forbidden", "registry operation failed"),
            (fetch + "unknown: after the copy", "registry operation failed"),
            (transport + "context deadline exceeded", "registry request timed out"),
            (transport + "dial tcp: i/o timeout", "registry request timed out"),
            (transport + "connection refused", "registry operation failed"),
            (f"{ref} resolves to None after the copy, not sha256:123", "registry digest verification failed"),
            (f"{ref} serves bytes that do not match its digest", "registry digest verification failed"),
        ):
            with self.subTest(expected=expected):
                self.assertEqual(pb.registry_failure(publish.Refused(message)), expected)

    def test_destinations_redaction_and_idempotent_retry(self):
        self.build()
        self.invoke()
        self.assertEqual(set(self.registry), set(self.destinations()))
        self.assertEqual(self.registry[f"{REGISTRY}/{pb.IMAGE}:{VERSION}"], self.server_digest)
        self.assertEqual(self.registry[f"{REGISTRY}/{pb.AGENT_IMAGE}:{VERSION}"], self.agent_digest)
        self.invoke()
        text = self.log.getvalue()
        self.assertEqual(text.count("pushed"), 5)
        self.assertEqual(text.count("unchanged"), 5)
        self.assertEqual(len(self.copies), 5)
        self.assertIn(SHA, text)
        self.assertNotIn(REGISTRY, text)
        self.assertNotIn(KEY, text)

    def test_previous_chart_version_is_untouched(self):
        self.build()
        old = f"{REGISTRY}/remediation-orchestrator:1.1.0"
        self.registry[old] = "sha256:" + "a" * 64
        self.invoke()
        self.assertEqual(self.registry[old], "sha256:" + "a" * 64)
        self.assertEqual(len(self.registry), 6)

    def test_conflict_anywhere_prevents_all_copies(self):
        self.build()
        for reference in self.destinations():
            with self.subTest(reference=reference):
                existing = {reference: "sha256:" + "b" * 64}
                self.registry = existing.copy()
                with self.assertRaises(SystemExit) as error:
                    self.invoke()
                self.assertEqual(self.registry, existing)
                self.assertFalse(self.copies)
                self.assertIn("tag already holds a different digest", str(error.exception))
                self.assertNotIn(REGISTRY, str(error.exception))
                self.assertNotIn(KEY, str(error.exception))

    def test_partial_failure_recovers_without_recopying_completed_artifacts(self):
        self.build()
        for reference in self.destinations():
            with self.subTest(reference=reference):
                self.registry, self.copies = {}, []
                self.fail_copy = reference
                with self.assertRaises(SystemExit) as error:
                    self.invoke()
                self.assertIn("copy and verify", str(error.exception))
                self.assertNotIn(REGISTRY, str(error.exception))
                self.assertNotIn(KEY, str(error.exception))
                completed = set(self.registry)
                self.fail_copy, self.copies = None, []
                self.invoke()
                self.assertEqual(set(self.registry), set(self.destinations()))
                self.assertTrue(completed.isdisjoint(self.copies))

    def test_damaged_existing_agent_index_prevents_server_copies(self):
        self.build()
        self.registry[f"{REGISTRY}/{pb.AGENT_IMAGE}:{VERSION}"] = self.agent_digest
        self.missing_manifest = "/" + pb.AGENT_IMAGE + "@"
        with self.assertRaises(SystemExit):
            self.invoke()
        self.assertFalse(self.copies)

    def test_wrong_agent_pin_to_server_digest_rejected(self):
        self.server_digest = self.build_one(self.bundle, pb.CHARTS)
        self.build_one(self.agent_bundle, pb.AGENT_CHARTS, role="agent", pin=self.server_digest)
        with self.assertRaises(SystemExit):
            self.invoke()
        self.assertFalse(self.registry)

    def assert_rejected_before_authentication(self):
        self.authenticated = False
        self.resolves.clear()
        self.copies.clear()
        self.registry.clear()
        with self.assertRaises(SystemExit):
            self.invoke()
        self.assertFalse(self.authenticated)
        self.assertFalse(self.resolves)
        self.assertFalse(self.copies)
        self.assertFalse(self.registry)

    def test_shared_image_with_matching_chart_pins_is_rejected(self):
        server = self.build_one(self.bundle, pb.CHARTS)
        agent = self.build_one(
            self.agent_bundle,
            pb.AGENT_CHARTS,
            role="agent",
            entrypoints={"amd64": ["/bin/maestro"], "arm64": ["/bin/maestro"]},
        )
        self.assertEqual(server, agent)
        self.assert_rejected_before_authentication()

    def test_swapped_images_with_matching_chart_pins_are_rejected(self):
        self.build(
            server={"entrypoints": {"amd64": ["/bin/agent"], "arm64": ["/bin/agent"]}},
            agent={"entrypoints": {"amd64": ["/bin/maestro"], "arm64": ["/bin/maestro"]}},
        )
        self.assert_rejected_before_authentication()

    def test_invalid_outputs_prevent_authentication(self):
        options = [
            {"arches": ("amd64",)},
            {"arches": ("amd64", "amd64")},
            {"config_arch": "mips"},
            {"revision": "b" * 40},
            {"version": "1.2.1"},
            {"app_version": "1.2.1"},
            {"pin": "sha256:" + "0" * 64},
            {"tag": VERSION},
            *({"alias": path} for path in ("./values.yaml", "/values.yaml", "values.yaml", "requirements.yaml")),
        ]
        for role, binary, other in (("server", "/bin/maestro", "/bin/agent"), ("agent", "/bin/agent", "/bin/maestro")):
            for option in options + [
                {"entrypoints": {"amd64": [other]}},
                {"entrypoints": {"arm64": [other]}},
                {"entrypoints": {"arm64": None}},
                {"entrypoints": {"arm64": [binary, "--extra"]}},
            ]:
                with self.subTest(role=role, option=option), tempfile.TemporaryDirectory() as temp:
                    self.root = Path(temp)
                    self.bundle = self.args.bundle = self.root / "output/server"
                    self.agent_bundle = self.args.agent_bundle = self.root / "output/agent"
                    self.build(**{role: option})
                    self.assert_rejected_before_authentication()

    def test_mismatched_selected_source_or_version(self):
        self.build()
        for name, value in (("sha", "b" * 40), ("sha", "invalid"), ("version", "1.2.1"), ("version", "1.2.0\nother=1")):
            with (
                self.subTest(name=name, value=value),
                patch.object(self.args, name, value),
                self.assertRaises(SystemExit),
            ):
                self.invoke()
        self.assertFalse(self.registry)

    def test_cross_plan_collision_is_rejected_before_authentication(self):
        self.build()
        original = publish.plan

        def collide(args, root, index):
            result = original(args, root, index)
            result[0].repository = REGISTRY + "/collision"
            return result

        with patch.object(publish, "plan", side_effect=collide), self.assertRaises(SystemExit):
            self.invoke()
        self.assertFalse(self.registry)

    @unittest.skipUnless(
        os.environ.get("PUBLISH_TEST_ORAS") and os.environ.get("PUBLISH_TEST_YQ"),
        "set pinned ORAS and yq paths for loopback integration",
    )
    def test_real_oras_loopback_publication_and_recovery(self):
        self.build()
        self.args.oras = Path(os.environ["PUBLISH_TEST_ORAS"])
        self.args.yq = Path(os.environ["PUBLISH_TEST_YQ"])
        original = publish.Oras
        with Registry() as registry:
            prefix = registry.host + "/example/private"
            agent_chart = "example/private/" + next(iter(pb.AGENT_CHARTS))

            def local_client(path, plain_http, config):
                self.assertFalse(plain_http)
                self.assertNotIn("NGC_API_KEY", os.environ)
                self.assertNotIn("NVCR_REGISTRY", os.environ)
                return original(path, True, config)

            def invoke():
                with (
                    patch.dict(os.environ, NGC_API_KEY=KEY, NVCR_REGISTRY=prefix),
                    patch.object(pb, "REGISTRY", re.compile(re.escape(prefix))),
                    patch.object(publish, "Oras", side_effect=local_client),
                    redirect_stdout(self.log),
                ):
                    pb.run(self.args)

            registry.failures[agent_chart] = 403
            with self.assertRaises(SystemExit) as error:
                invoke()
            self.assertEqual(
                str(error.exception), "Publication failed during preflight for maestro-relay-agent: HTTP 403 Forbidden."
            )
            self.assertFalse(any(method in ("POST", "PATCH", "PUT", "DELETE") for method, _ in registry.requests))
            registry.failures.clear()

            # A late relay chart copy fails after server artifacts and the agent
            # image were copied. The rerun completes only the missing chart.
            registry.write_failures[agent_chart] = 500
            with self.assertRaises(SystemExit) as error:
                invoke()
            # The fixture sends HTTP 500 with OCI DENIED. ORAS only exposes the OCI code.
            self.assertEqual(
                str(error.exception),
                "Publication failed during copy and verify for maestro-relay-agent: registry reported DENIED.",
            )
            self.assertEqual(sum(bool(r["tags"]) for r in registry.repositories.values()), 4)
            registry.write_failures.clear()
            registry.requests.clear()
            invoke()
            self.assertEqual(sum(bool(r["tags"]) for r in registry.repositories.values()), 5)
            writes = [
                (method, path) for method, path in registry.requests if method in ("POST", "PATCH", "PUT", "DELETE")
            ]
            self.assertTrue(writes)
            self.assertTrue(all("/" + agent_chart + "/" in path for _, path in writes))
            registry.requests.clear()
            invoke()
            self.assertFalse(any(method in ("POST", "PATCH", "PUT", "DELETE") for method, _ in registry.requests))
            # A conflicting final destination blocks even the absent server
            # destination, before any manifest/blob write.
            source = registry.repositories["example/private/" + pb.AGENT_IMAGE]
            registry.repositories[agent_chart]["manifests"][self.agent_digest] = source["manifests"][self.agent_digest]
            registry.repositories[agent_chart]["tags"][VERSION] = self.agent_digest
            registry.repositories["example/private/" + pb.IMAGE]["tags"].clear()
            registry.requests.clear()
            with self.assertRaises(SystemExit):
                invoke()
            self.assertFalse(any(method in ("POST", "PATCH", "PUT", "DELETE") for method, _ in registry.requests))
            self.assertNotIn(prefix, self.log.getvalue())
            self.assertNotIn(KEY, self.log.getvalue())

    def test_registry_path_and_file_safety(self):
        self.build()
        for registry in ("", "example.org/org/team", "nvcr.io/org/../team", "nvcr.io/org/team:tag"):
            with self.assertRaises(SystemExit):
                self.invoke(registry)
        path = self.agent_bundle / "link"
        path.symlink_to(self.agent_bundle / "index.json")
        with self.assertRaises(SystemExit):
            self.invoke()
        path.unlink()
        os.link(self.agent_bundle / "index.json", path)
        with self.assertRaises(SystemExit):
            self.invoke()
        path.unlink()
        for blob in (self.agent_bundle / "blobs/sha256").iterdir():
            blob.write_bytes(b"corrupt")
        with self.assertRaises(SystemExit):
            self.invoke()
        self.assertFalse(self.registry)


if __name__ == "__main__":
    unittest.main()
