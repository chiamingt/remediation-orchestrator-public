# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Runtime of the nro_oci_attest launcher; publish.py signs through the same checks.

Contract: the nro_oci_attest section of docs/reference/bazel-rules.md.
"""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from oci_spec import BUNDLE_TYPE, INDEX, SHA256, SLSA_PROVENANCE, STATEMENT_TYPE

# Flags that would sign something other than the managed statement, or not as a
# Sigstore bundle with a DSSE envelope.
MANAGED = ("statement", "predicate", "type", "hash", "new-bundle-format")


class Refused(Exception):
    pass


def flag_name(argument):
    """The flag an argument spells, without dashes and value, or None."""
    if not argument.startswith("-") or argument in ("-", "--"):
        return None
    return argument.lstrip("-").split("=", 1)[0]


def refuse_managed(arguments, environment):
    """Refuses every argument, and every environment variable, that spells a managed flag."""
    for flag in MANAGED:
        name = "COSIGN_" + flag.upper().replace("-", "_")
        if name in environment:
            raise Refused(f"{name} is not accepted: this target signs its own provenance statement")
    for argument in arguments:
        if flag_name(argument) in MANAGED:
            raise Refused(f"{argument} is not accepted: this target signs its own provenance statement")


def check_subject(statement_path, layout, digest_file):
    """Checks the statement's subject against the bundle root; returns the root digest and parsed index."""
    match = SHA256.fullmatch(digest_file.read_text().strip())
    if not match:
        raise Refused(f"{digest_file} is not a sha256 digest file")
    root = match.group(1)
    blob = layout / "blobs" / "sha256" / root
    data = blob.read_bytes()
    if hashlib.sha256(data).hexdigest() != root:
        raise Refused(f"{blob} does not match the digest sha256:{root}")
    index = json.loads(data)
    if not isinstance(index, dict) or index.get("mediaType") != INDEX or index.get("artifactType") != BUNDLE_TYPE:
        raise Refused(f"sha256:{root} is not an NRO bundle index")

    statement = json.loads(statement_path.read_bytes())
    if not isinstance(statement, dict):
        raise Refused(f"{statement_path} is not an in-toto statement")
    if statement.get("_type") != STATEMENT_TYPE:
        raise Refused(f"statement type {statement.get('_type')!r} is not {STATEMENT_TYPE}")
    if statement.get("predicateType") != SLSA_PROVENANCE:
        raise Refused(f"predicate type {statement.get('predicateType')!r} is not {SLSA_PROVENANCE}")
    subjects = statement.get("subject")
    if not isinstance(subjects, list) or len(subjects) != 1 or not isinstance(subjects[0], dict):
        raise Refused("the statement must have exactly one subject")
    if subjects[0].get("digest") != {"sha256": root}:
        raise Refused(f"the statement subject {subjects[0].get('digest')!r} is not the bundle root sha256:{root}")
    return f"sha256:{root}", index


def resolve(files, name):
    # The generated launcher passes canonical runfiles paths, as $(rlocationpath)
    # gives them; resolve them from the main repository without inferring the
    # caller's repository from this file's location.
    path = files.Rlocation(name, source_repo="")
    if not path or not Path(path).exists():
        raise Refused(f"runfile not found: {name}")
    return Path(path).absolute()


def bundle_inputs(*, layout, **paths):
    """Resolves a generated launcher's runfiles paths.

    Returns the layout directory and a dict of the other keyword names' absolute paths.
    """
    # Explicit-path publishers do not require a Bazel runfiles tree.
    from python.runfiles import runfiles

    files = runfiles.Create()
    if files is None:
        raise Refused("Bazel runfiles are unavailable")
    paths = {key: resolve(files, name) for key, name in paths.items()}
    # A manifest may list a directory or each file in it; a file resolves either way.
    return resolve(files, layout + "/oci-layout").parent, paths


def enter_working_directory():
    """Changes to the directory bazel run started in, so operator paths resolve there."""
    working_directory = os.environ.get("BUILD_WORKING_DIRECTORY")
    if working_directory:
        os.chdir(working_directory)


def attest_blob(cosign, statement, arguments):
    """Runs native cosign attest-blob on the managed statement; returns its exit status."""
    return subprocess.run([str(cosign), "attest-blob", "--statement", str(statement), *arguments]).returncode


def launch(*, bundle, cosign, statement, layout, digest):
    """Entry point of a generated launcher; the keyword arguments are runfiles paths."""
    try:
        layout, paths = bundle_inputs(layout=layout, cosign=cosign, statement=statement, digest=digest)
        arguments = sys.argv[1:]
        root, _ = check_subject(paths["statement"], layout, paths["digest"])
        refuse_managed(arguments, os.environ)
    except (Refused, OSError, ValueError) as error:
        print(f"nro_oci_attest {bundle}: {error}", file=sys.stderr)
        sys.exit(1)
    print(
        f"nro_oci_attest {bundle}: the statement's subject is the bundle root {root}; running cosign attest-blob",
        file=sys.stderr,
    )
    enter_working_directory()
    sys.exit(attest_blob(paths["cosign"], paths["statement"], arguments))
