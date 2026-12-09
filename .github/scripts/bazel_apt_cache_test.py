# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from bazel_apt_cache import prepare_archive


class PrepareArchiveTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.cache = self.root / "cache"
        self.cache.mkdir()
        self.cas = self.cache / "content_addressable" / "sha256"
        self.package = b"pinned package"
        self.digest = hashlib.sha256(self.package).hexdigest()
        self.entry = self.cas / self.digest
        self.entry.mkdir(parents=True)
        (self.entry / "file").write_bytes(self.package)
        (self.entry / "id-reference").touch()
        self.lock = self.root / "packages.lock.json"
        self.write_lock(self.digest)

    def write_lock(self, *digests):
        self.lock.write_text(
            json.dumps({"packages": [{"sha256": digest} for digest in digests]}),
            encoding="utf-8",
        )

    def test_leaves_only_pinned_entries_and_their_metadata(self):
        self.write_lock(self.digest, self.digest)
        unrelated = self.cas / ("0" * 64)
        unrelated.mkdir()
        other_hash_type = self.cas.parent / "sha512"
        other_hash_type.mkdir()

        self.assertEqual(prepare_archive(self.cache, [self.lock]), 1)

        self.assertEqual(list(self.cas.iterdir()), [self.entry])
        self.assertEqual((self.entry / "file").read_bytes(), self.package)
        self.assertTrue((self.entry / "id-reference").is_file())
        self.assertFalse(other_hash_type.exists())

    def test_rejects_missing_new_pin_before_pruning(self):
        new_digest = "0" * 64
        self.write_lock(new_digest)

        with self.assertRaisesRegex(ValueError, new_digest):
            prepare_archive(self.cache, [self.lock])

        self.assertTrue(self.entry.is_dir())

    def test_rejects_corrupt_package(self):
        (self.entry / "file").write_bytes(b"corrupt package")

        with self.assertRaisesRegex(ValueError, self.digest):
            prepare_archive(self.cache, [self.lock])

    def test_rejects_empty_inventory(self):
        self.write_lock()

        with self.assertRaisesRegex(ValueError, "No locked APT packages"):
            prepare_archive(self.cache, [self.lock])


if __name__ == "__main__":
    unittest.main()
