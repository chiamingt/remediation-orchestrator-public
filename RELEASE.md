# Release Policy

This document describes how NVIDIA Remediation Orchestrator (NRO) is branched,
versioned, tested, published, and supported. The release manager coordinates QA
and reviews the candidate's check results.

## Experimental project and module lifecycle

NRO is Experimental and intended for evaluation. Interfaces, configuration,
and behavior may change incompatibly. This policy does not publish a release
or change earlier releases' terms.

The [module catalog](MODULES.md) lists each module and named family with its
lifecycle. Modules inherit Experimental unless they declare an override.
Experimental modules can change incompatibly. Stable modules are recommended
by maintainers under their documented conditions and guarantees. Deprecated
modules explain why they are deprecated and whether removal is scheduled.
They may remain as references for future replacements. Prerequisites describe
required external services, tools, credentials, and access.

A stable release tag records QA approval through the process below. It does
not promote Experimental modules to Stable or establish an SLA. The
maintenance window in this document identifies which release series receives
selected fixes. Read module prerequisites and release-specific compatibility
and migration notes before upgrading.

Every release's notes must state the project lifecycle and identify lifecycle
changes, breaking changes, migrations, and unavailable prerequisites relevant
to that release. The release workflow adds the project notice and module catalog
link to the reviewed version-specific notes. Maintainers review release-specific
lifecycle, compatibility, and migration information before approving the selected
candidate for promotion.

## TL;DR

- Deploy the latest stable `vX.Y.Z` tag from the current minor release series.
- Use `main` for ongoing development and `vX.Y.Z-rc.N` tags for candidate testing.
- Maintainers sign and push RC tags. **Release** verifies each tag before
  starting candidate checks.
- QA approval happens outside GitHub. A maintainer pushes a signed stable tag
  at the approved RC commit to start publication.
- Each patch version has its own branch. Published tags and branches stay fixed.
- Only the current minor series receives patches. Publishing a new minor release
  ends support for the previous series.

## Branches

A branch is an evolving line of work; a tag names a fixed commit. The `-rc.N`
suffix belongs to the tag, never to the branch name.

| Branch | Purpose |
| --- | --- |
| `main` | Reviewed development for future releases. |
| `release/X.Y.Z` | Fixes and QA for one specific release version. |

### Main Branch

Keep `main` releasable through normal review and CI. A passing commit on `main`
is not an externally approved release. Feature work belongs here; maintainers
or agents select the fixes that also need to reach a release branch.

### Release Branches

**Release** creates `release/X.Y.Z` at a verified `vX.Y.Z-rc.1` commit on `main`
when the branch is missing. All candidates for that version share the branch
while QA and fixes advance it. Once the stable tag is created, leave the branch
unchanged, even if GitHub release publication still needs to be retried.

Patch versions use separate branches. For example, `release/0.11.0` and
`release/0.11.1` each have their own candidate cycle and final tag. See
[Patch Releases](#patch-releases) for the branch starting point.

### Tag Naming

Versions use `vX.Y.Z`: `X` is the major version, `Y` the minor version, and `Z`
the patch version. The candidate number `N` starts at 1 for each version.

- **`vX.Y.Z-rc.N`** identifies a release candidate, such as `v0.11.0-rc.2`.
  RC tags start candidate checks; they do not publish GitHub prereleases.
- **`vX.Y.Z`** identifies a stable release, such as `v0.11.0` or `v0.11.1`.
  A maintainer signs and pushes this tag at the approved candidate's exact
  commit to start publication.

Never move or reuse a release tag for a different commit.

## Release Cadence

[Governance](GOVERNANCE.md#releases) sets a planning target of at least one minor
release per quarter. Patch releases ship as fixes warrant them; security releases
ship after coordinated disclosure and validation. These are planning guidelines,
not a fixed QA duration or delivery SLA.

Record the source revision, configuration, and scope for each validation run.

Minor releases undergo QA of the application as a whole. Patch-release QA focuses
on the fix and affected behavior, with scope based on severity and risk. Every
published release goes through external approval.

### Minor Releases

1. Select a reviewed commit on `main` that contains the release workflows and
   confirm its CI results.
2. Sign and push tag `vX.Y.0-rc.1` at that commit. **Release** creates branch
   `release/X.Y.0` and starts candidate checks.
3. QA tests that tagged revision. Apply selected fixes to the release branch and
   sign and push the next RC tag for each revision selected for QA.
4. Push the signed stable tag `vX.Y.0` at the approved RC commit. See
   [Final Publication](#final-publication).

### Patch Releases

Start each patch from the latest lower stable Git tag in the same minor series.
For example, to follow `v0.11.0`:

1. Create branch `release/0.11.1` from tag `v0.11.0`.
2. Apply the selected fixes, normally through reviewed PRs with passing CI.
3. Sign and push tag `v0.11.1-rc.1` at the resulting commit. **Release** starts
   checks for that candidate.
4. After QA approves a candidate, push the signed stable tag `v0.11.1` at that
   commit. See [Final Publication](#final-publication).

A new branch created automatically from an initial RC must start at a commit on
`main`. Creating a maintenance branch first allows it to carry selected fixes
from the previous stable revision instead.

### Sign and Push an RC Tag

Maintainers or agents manage cherry-picks and release-branch changes. Merge changes
into `main` first where applicable. These workflows do not open backport PRs.
Maintainers decide which changes belong in the release, including features and
breaking changes, and review compatibility and migration needs before promotion.

Maintainers with upstream tag creation access use a signing key registered with
GitHub. See [Signing tags](https://docs.github.com/en/authentication/managing-commit-signature-verification/signing-tags)
for key setup. Use the next sequential RC number and the release-branch commit
selected for QA. Candidate checks require the preceding RC to point to that
commit or one of its ancestors.

This example tags the tip of `release/0.11.0` as the second candidate. Verify the
signature locally before pushing. For SSH signing, `git verify-tag` reads trusted
public keys from the file configured in `gpg.ssh.allowedSignersFile`.

```sh
git fetch upstream &&
  git tag -s -m "Release candidate v0.11.0-rc.2" v0.11.0-rc.2 upstream/release/0.11.0 &&
  git verify-tag v0.11.0-rc.2 &&
  git push upstream refs/tags/v0.11.0-rc.2
```

### Candidate Checks

After validating the RC, **Release** starts **CI**, **Helm**, **MiniSlurm**,
**Dependency license check**, **Apache license headers**, **Secret Scan (Pulse)**, and **CodeQL**
against its tag. Together these run the build, tests, Gazelle/tidy, license
checks, secret scan, and CodeQL analysis on the candidate revision.

Follow the individual runs in Actions. Success of the dispatching job means the
checks were started, not that they passed. Review outstanding security findings;
a successful or skipped scan does not establish that there are no findings.
Checks do not replace QA, and no candidate run publishes a GitHub release.

### Preparing release notes

Every stable release requires `release-notes/vX.Y.Z.md` in the selected
candidate. For example, `v0.12.0-rc.2` publishes `release-notes/v0.12.0.md`.
Notes may be drafted and reviewed in any tool; publication reads only the
committed Markdown file.

1. Copy the finished draft into the version's file. Summarize user-visible
   changes and any upgrade actions, prerequisites, or known limitations that
   apply. Use absolute links so references work on the GitHub release page.
2. Submit the file through the normal reviewed PR process, before the first RC
   or during release-branch stabilization. Keep earlier versions' files unchanged.
3. Select an RC that contains the final notes and obtain approval for that
   revision and its notes.
4. Push the signed stable tag at the approved RC commit. See
   [Final Publication](#final-publication).

Use whatever Markdown headings suit the release. Omit `Project lifecycle` and
`Promotion`: the workflow adds those sections before the reviewed text. Put
one-time context in the notes itself; for `v0.12.0`, explain that this is the first
public release and continues the earlier private version sequence. Maintainers
review Markdown content and rendering; the script does not parse it.

Candidate checks validate the file when present, before starting the other CI
workflows. A missing file is allowed during stabilization, but promotion requires
a nonempty regular file. There is no fallback to generated notes. The complete
release body must fit the publication action's 124999 UTF-16 code-unit limit;
oversized bodies stop publication.

Later edits on `main` or a newer release-branch tip do not change the selected
RC's notes. Before the stable tag is created, revise them by committing the edit
and approving a new RC. Once that tag exists, follow
[Retry and Recovery](#retry-and-recovery); never move an existing tag.

### Final Publication

Before pushing the stable tag, confirm that an RC tag for the same version and
approved commit has GitHub's **Verified** badge. If the approved commit is the
latest candidate and lacks a verified tag, sign and push the next RC tag at
that commit.

After QA approval, a maintainer creates an SSH-signed, annotated tag `vX.Y.Z`
at the exact approved RC commit and pushes the tag to the upstream repository.
The signed tag push confirms that the selected RC is ready for publication.
The workflow takes the source SHA from that push.
Use `git tag -s` with an SSH signing key registered on the GitHub account
you use to push the tag. Keep the key registered through publication so a
draft preparation retry can verify the tag.

Use this process for RCs cut after the **Stable release tag** trigger workflow
merges into `main`. The RC commit must include that workflow because GitHub
loads the trigger from the tagged commit.

The tag push starts **Stable release tag**. Its successful completion starts
**Release** from `main` and begins draft preparation in `release-signing`.

**Release** checks the stable tag's signature against the pusher's registered
GitHub SSH signing keys and verifies the matching RC tag before creating a draft.
For patches, the first candidate must descend from the latest lower stable Git
tag in the same minor series.

The workflow uses helpers from `main` to prepare the source archive, CycloneDX
source dependency SBOM, provenance, and release notes. The body includes an
Experimental project notice and a Promotion section recording the matching RC
tag, source SHA, and promotion-run URL. See
[SECURITY.md](SECURITY.md#release-dependency-sbom) for the SBOM's coverage.

The workflow signs the checksum manifest for the source archive, SBOM, and
provenance. Open the draft from the workflow run summary to review its notes
and attachments. If `release-publish` has required reviewers, a reviewer opens
**Review deployments** in the run and approves the publish job. With no
required reviewers, the job proceeds automatically.

The publish job compares the draft notes and downloaded attachments with what
the preparation job produced. It also rechecks the manifest signature and
remote stable tag. Just before publishing a patch, it refreshes the tags and
rechecks patch ancestry. The release stays a draft if `rc.1` doesn't descend from
the latest lower stable tag in the same minor series. Both jobs use the built-in
`GITHUB_TOKEN` with `contents: write` to upload the draft and publish the verified
release.

The candidate must contain a regular `MODULES.md` file for the first publication
attempt. For an existing draft whose candidate lacks that file, the catalog link
describes the trusted workflow revision.

### Verify a source release

Check the stable tag's **Verified** badge under **Releases → Tags** on GitHub.
Use Git, OpenSSH with `ssh-keygen -Y`, `shasum`, and Python 3 to verify the
release files. Save the [release signing public key](#release-signing-public-key)
as `release-signing.pub`.
In a clone of the public repository, download the attached
`nro-source.tar.gz`, `nro-source-sbom.cdx.json`,
`provenance.json`, `SHA256SUMS`, and `SHA256SUMS.sig` into the same directory.

Set `tag` to the stable version you downloaded, then run:

```bash
(
  set -e
  git fetch --no-tags origin "refs/tags/$tag:refs/tags/$tag"
  printf 'nro-release namespaces="nro-source-release" %s\n' "$(cat release-signing.pub)" > manifest_signer
  ssh-keygen -Y verify -f manifest_signer -I nro-release -n nro-source-release \
    -s SHA256SUMS.sig < SHA256SUMS
  shasum -a 256 -c SHA256SUMS
  signed_tag=$(git for-each-ref --format='%(tag)' "refs/tags/$tag")
  commit=$(git rev-parse "refs/tags/$tag^{commit}")
  python3 - "$tag" "$signed_tag" "$commit" <<'PY'
import json
import sys
from pathlib import Path

tag, signed_tag, commit = sys.argv[1:]
if signed_tag != tag:
    raise SystemExit(f"signed tag name {signed_tag!r} does not match {tag!r}")
provenance = json.loads(Path("provenance.json").read_text(encoding="utf-8"))
if provenance.get("tag") != tag or provenance.get("commit") != commit:
    raise SystemExit("provenance.json does not match the verified tag and commit")
PY
)
```

All verification commands must succeed. For builds that require Git-derived
version stamps, check out the verified tag.

### Release signing public key

Before pushing the first signed stable tag, a maintainer publishes the manifest
signing public key and its SHA-256 fingerprint here on `main`. The public key
must match `RELEASE_SIGNING_PUBLIC_KEY` in both release environments.

## Which Version Should I Use?

| Goal | Revision |
| --- | --- |
| Deploy a supported release | Latest stable tag in the current minor series. |
| Test a candidate with QA | The specific RC tag selected for that QA cycle. |
| Develop or evaluate unreleased changes | A reviewed commit on `main`. |

Use the source revision named by the tag when reproducing a release issue.
A branch tip can advance during QA and may differ from the tested candidate.

## Support Policy

NRO supports the latest stable minor series (`X.Y`) through its latest patch
(`Z`). Selected bug and security fixes ship as new patch releases in that series.
New features ship in a future minor release.

When a new minor release is published, the previous series becomes end-of-life
(EOL) and receives no further patches. For example, `v0.12.0` ends support for
`v0.11.*`. There is no separate long-term maintenance tier; users of an older
minor series should upgrade to the current series to receive fixes.

Support applies to the minor series, not to an indefinitely maintained branch.
A published `release/X.Y.Z` branch stays fixed; supported fixes go into the next
patch version's branch and candidate cycle.

## Backward Compatibility

Follow [Governance](GOVERNANCE.md#releases) for versioning and migration guidance.
Release notes identify breaking changes and explain migration when behavior or
public interfaces change incompatibly. Maintainers review feature
and breaking changes during release-branch stabilization; candidate automation
does not infer compatibility from commit titles.

[Deprecated public interfaces](GOVERNANCE.md#deprecation-and-project-retirement)
receive migration guidance. State the removal release when one is scheduled.
Otherwise, state that no removal release is scheduled. Preserve the
interfaces needed to replay recorded workflow histories. When practical, removal
waits for the next major version.

## Maintainer Operations

### Repository Setup

Activate this process after the upstream source-authority handoff. The generated
distribution remains governed by its existing contribution policy. Apache source
preparation does not announce public availability. Earlier evaluation-only
releases must continue from pre-conversion revisions with their original terms.

- Enable GitHub Actions and allow the actions referenced by the release and CI
  workflows. Candidate checks use the built-in `GITHUB_TOKEN`.
- Protect `main` and `release/**` with reviews and existing CI checks. Allow
  release-branch creation before checks have run on the new branch.
- Before rollout, an administrator or someone with **Edit repository rules**
  enables a tag ruleset with **Restrict creations** for stable tags. Grant bypass
  only to the designated maintainer team and exclude RC tags. Keep tag update
  and deletion protections in a separate ruleset. A maintainer pushing a stable
  tag needs repository **Write** access.
- A repository administrator creates `release-signing` and `release-publish`.
  Restrict both environments to the `main` branch. Keep draft preparation in
  `release-signing` automatic. Configure required reviewers on
  `release-publish` when a human check is needed. Choose maintainers with
  repository **Write** access so they can inspect drafts.
- A repository administrator manages immutable releases in repository settings.
  Publication runs with either setting. If enabled, confirm GitHub marks the
  staging release **Immutable**.
- In `release-signing`, store the manifest signing private key as
  the `RELEASE_SIGNING_KEY` environment secret. In both environments, set
  `RELEASE_SIGNING_PUBLIC_KEY` to the matching public key.
- Configure the release environments in staging and point **Release** at that
  repository. Confirm a user with **Write** access outside the maintainer team
  cannot create a stable tag. Push a signed stable tag for a verified RC.
  Check that publication waits for required reviewers and proceeds automatically
  without them. Verify the published release and confirm that untrusted tags and
  changed drafts block publication.

Candidate checks use explicit dispatches with `actions: write`, rather than
relying on workflow-created branch or tag pushes to trigger another workflow.

### Private image and chart publication

**Publish image and charts** runs on each push to `main`. For signed RC tags,
including backports, **Release** dispatches it on `main` with the exact tag
and SHA. The publisher verifies the RC signature again on manual retries.
After the approved, signed GitHub release is published, **Release** dispatches
the publisher with the stable tag and its commit. Each dispatch starts a separate run. Check that run for the
result before consuming any of the five artifacts. Candidate checks and
QA proceed independently.

| Source | Image and chart version |
| --- | --- |
| Push to `main` | `0.0.0-main.g<full-commit-sha>` |
| `vX.Y.Z-rc.N` | `X.Y.Z-rc.N` |
| `vX.Y.Z` | `X.Y.Z` |

The `0.0.0` release sandbox is excluded. From the selected revision the
workflow builds `//:flat_registry_bundle` and
`//:relay_agent_flat_registry_bundle` in the same isolated source checkout and
Bazel invocation, with the same selected version and source SHA. Older release branches
must include the packaging changes before cutting a new candidate. Leave
published tags fixed. The original `//:charts_with_image_bundle` and source
chart keep their existing names. The existing
`//:relay_agent_chart_with_image_bundle` and relay source chart also retain their
names for consumers using separate image and chart prefixes.

All repositories sit directly below the configured private prefix.

| Repository | Contents |
| --- | --- |
| `remediation-orchestrator-image` | Linux amd64 and arm64 image index |
| `remediation-orchestrator` | Server chart |
| `remediation-orchestrator-bootstrap` | Bootstrap chart |
| `remediation-orchestrator-relay-agent` | Linux amd64 and arm64 relay agent image index |
| `maestro-relay-agent` | Relay agent chart |

Use explicit versions. Keep the same Helm release name, namespace and naming
overrides during upgrades. The server and bootstrap charts record the source SHA
and pin the server image index digest. Set
`image.repository` to `<prefix>/remediation-orchestrator-image` and keep the packaged
digest and empty tag. Version stamping can change the digest between a
candidate and its promotion.

The relay package records the same source SHA and version and pins the relay
image index digest. Set its `image.repository` to
`<prefix>/remediation-orchestrator-relay-agent` and preserve the digest and empty
tag. The flat relay chart package is renamed to
`maestro-relay-agent` so its repository cannot collide
with the relay image. Its `helm.sh/chart` label changes with the package name.
Standalone installations retain the source chart's default resource names and selectors.
Keep the Helm release name, namespace and naming overrides during upgrades and
update chart dependencies and label-based rules. The relay remains a separate
installation, disabled by default and absent from the server Helmfile stack.

For a dependency, Helm uses its alias or, without an alias, its package name.
Keep existing dependency aliases. When switching an unaliased dependency from
the source chart to the published package, set its alias to
`remediation-orchestrator-relay-agent` to preserve the parent values key,
resource names and selectors.

Both components participate in one all-destination preflight. A pre-existing
conflict or unreadable destination blocks every copy, including conflicts in
the relay artifacts. This keeps a version from starting publication with a
known inconsistent destination. Copies are sequential and are not atomic:
a later failure can leave a partial release. Retrying the same build skips
matching digests and completes missing artifacts. This couples publication
readiness while preserving independent installation and upgrades.

Before transferring tag ownership, coordinate with existing publishers. The
workflow queue serializes its own runs and cannot lock an independent registry
writer. Assign one writer to each repository and version; leave existing tags
fixed. Verify downstream references and the renamed chart before switching
publishers.

Before enabling publication, restrict the `dsx-publish` environment to the
`main` branch, secure creation and updates of release refs, and verify that
each job gets an isolated, disposable runner. Set the environment secrets
`NVCR_REGISTRY` (the private `nvcr.io/<org>/<team>` prefix) and `NGC_API_KEY`
(the publisher service key). Keep both out of repository secrets and PR jobs.
Keep all five repositories private and restrict other writers. The workflow
records the source, version and digests in the run log.

The runtime base is shared by the server and relay agent. Publication records
source SHA, selected version, bundle roots and artifact digests. Each chart's
metadata binds its source and version to its exact image index digest; both
platform manifests are verified after copying. Preserve a restricted release
record of those references, index and child manifest digests, chart manifest
digests and build run before release use. Register and scan the final artifacts,
including both image platforms and the OCI chart, with private scanner access.
A successful push alone establishes neither scan coverage nor release approval.

The bundle statement is unsigned build metadata. This workflow does not produce
release signatures, SBOMs or third-party notices. Confirm the applicable runtime
and dependency redistribution approvals, shipped notices and corresponding
source obligations, vulnerability scan results, signed SBOM and artifact
signing requirements before distribution. Keep that release evidence private
where it includes private registry references. These obligations are separate
from publishing and do not add a deployment step.

### Retry and Recovery

Candidate checks and stable draft preparation share a job queue. Stable release
runs also queue through publication. RC checks can continue while a stable draft
waits for review.

- Rerun a failed **Publish image and charts** run for its original commit.
  For a missed release dispatch, run it on `main` with the existing `tag` and
  its full commit `sha`. This also works after GitHub release publication.
  The publisher checks all destinations first, skips matching digests and
  refuses conflicts. After a partial failure, verify all five references
  before use. Stop on a digest mismatch and investigate the original build.
- Run **Release** from the default branch with an existing RC `tag` to verify
  its signature and retry candidate checks. A retry may start additional CI runs
  for the same tag.
- Rerun the failed publish job for a transient failure on an intact draft. If
  the draft changed, rerun all jobs from the same stable tag to prepare it again.
  A maintainer with repository **Write** access removes unexpected attachments
  between runs. Leave the draft to the workflow during preparation and review.
  For wording-only corrections, edit the GitHub release notes after publication.
  If the workflow reports a failure after publication, verify the published
  release. Correct its source or attachments in a new version.
- Promotion stops if the stable tag points to the wrong commit or its signature
  fails verification against the pusher's GitHub SSH signing keys. Resolve the
  version choice with a maintainer.

### Unsigned First Candidate

If an unsigned `vX.Y.Z-rc.1` failed before the release branch was created,
recover the first candidate so **Release** can create the branch.

1. Confirm the upstream tag points to the approved starting SHA on `main`.
   Record that SHA. Confirm the failed run dispatched no candidate checks and
   both `release/X.Y.Z` and `vX.Y.Z` are absent.
2. Have a maintainer with upstream tag deletion permission delete the unsigned
   `vX.Y.Z-rc.1` tag. If a ruleset blocks deletion, ask a repository admin or
   ruleset editor to handle the exception and restore any temporary rule changes
   after deletion.
3. Remove any local copy of the unsigned tag. Sign `vX.Y.Z-rc.1` at the recorded
   commit, verify the signature locally, and push the tag.
4. Confirm **Release** creates `release/X.Y.Z` at that exact commit and dispatches
   candidate checks.

If the original tag points to a different commit or a signed `rc.1` still fails
verification after key setup, coordinate a fresh release version with the
release maintainer.
