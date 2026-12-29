# Bazel artifact rules

Use these rules and macros in your own Bazel module to package the NRO charts as Helm
archives and OCI layouts, then bundle them, optionally with an image. Launchers sign and
publish the bundle. [Artifact targets](../../BAZEL.md#artifact-targets) lists the targets
that `nro_helm` already declares, and
[Build and consume artifacts](../operations/artifacts.md) shows how to use the outputs.

Choose the rule or macro for your task:

| You want to | Use |
| --- | --- |
| Bundle both NRO charts with your image, with `image.digest` preset | [nro_charts_with_image_bundle](#nro_charts_with_image_bundle) |
| Bundle charts and an image without changing chart values | [nro_oci_bundle](#nro_oci_bundle) |
| Package one chart, or store a package as an OCI layout | [nro_helm_package](#nro_helm_package), [nro_helm_oci](#nro_helm_oci) |
| Sign a bundle's provenance with `bazel run` | [nro_oci_attest](#nro_oci_attest) |
| Push a bundle's image and charts with `bazel run`, optionally signing first | [nro_oci_publish](#nro_oci_publish) |

## Load the rules

Files under `bazel/private/` are implementation details. Load the rules and the
[providers](#providers) from `@nro_helm//bazel:defs.bzl`. This statement loads every rule:

```starlark
load(
    "@nro_helm//bazel:defs.bzl",
    "nro_charts_with_image_bundle",
    "nro_helm_oci",
    "nro_helm_package",
    "nro_oci_attest",
    "nro_oci_bundle",
    "nro_oci_publish",
)
```

## nro_helm_package

This rule packages one chart with the pinned Helm 4 `helm package`. It takes these
attributes:

| Attribute | Type | Meaning |
| --- | --- | --- |
| `srcs` | Labels, required | The chart's files, all from one repository and under `chart_root`, such as `@nro_helm//charts:remediation_orchestrator_package_srcs` |
| `chart_root` | String, required | The directory that holds `Chart.yaml`, such as `charts/remediation-orchestrator`. It is a normalized path relative to the root of the repository that owns `srcs`, not to the calling package |
| `chart_name` | String | Optional name in the staged Chart.yaml and archive. Use lowercase letters, digits and interior hyphens. Defaults to the source chart name |
| `version` | String | Packaged chart version (`helm package --version`). Default: the source version, or with `image` the release version or the digest version described below |
| `app_version` | String | Packaged `appVersion` (`helm package --app-version`). Default: the source value, or with `image` the packaged version in tag form |
| `image` | Label | A target whose only default output is an OCI image layout directory with one root, as for [nro_oci_bundle](#nro_oci_bundle) `image`. The action reads the root digest that the layout's `index.json` names, without reading image blobs, and presets it in `values.yaml`. The image checks of `nro_oci_bundle` apply when you bundle the package |
| `stamp` | Integer | Read stable status: `STABLE_NRO_REVISION` for the revision annotation described below and, for a chart pinned to `image` without `version`, `STABLE_NRO_VERSION`. Values: `1` always; `0` never; `-1` (default) only with `--stamp`. This does not control stamping of the image target |

With `image`, the action rewrites the staged `values.yaml` with the pinned yq. It expands
aliases and merges documents as Helm does, sets `image.digest` to the image's root digest,
and empties `image.tag`. The chart's `values.yaml` must have an `image.digest` key.
Rewriting can change YAML formatting and comments.

The packaged `version` and default `appVersion` depend on these conditions, and an
explicit `app_version` always sets `appVersion`. Find your case in the first column:

| Condition | Packaged `version` | `appVersion` without `app_version` |
| --- | --- | --- |
| `version` set | `version` | With `image`, `version` with `+` written as `_`; without `image`, the source value |
| `image`, no `version`, `stamp` in effect and `STABLE_NRO_VERSION` present | `STABLE_NRO_VERSION` | That version with `+` written as `_` |
| `image`, no `version`, and no stamping or no `STABLE_NRO_VERSION` | The digest version | That version with `+` written as `_` |
| No `image` and no `version` | The source version | The source value |

With `image`, an explicit `version` wins. Otherwise, with `stamp` in effect, the action uses
the stable status key `STABLE_NRO_VERSION`, the NRO release version, if that key is present.
Its value must be SemVer, such as `0.11.0` or `0.11.0-rc.15`. An invalid value fails the
action.

If `stamp` is not in effect or the key is absent, the action uses a *digest version*. It
adds the image's full 64-hex root digest to the source version as a SemVer pre-release
identifier. For example, `0.1.0` becomes `0.1.0-<hex>`. An existing pre-release, such as
`0.1.0-rc.1`, becomes `0.1.0-rc.1.<hex>`. Build metadata stays last.

With `image` and no `app_version`, the `appVersion` is the packaged version with `+`
written as `_`. That is the tag [nro_oci_publish](#runtime-flags) pushes the image under by
default, so `helm list` shows the image tag. An `--image-tag` at publish time does not
change it. Bundled charts with different versions get different `appVersion` values, and
their publish run needs an explicit `--image-tag`.

With `stamp` in effect and the stable status key `STABLE_NRO_REVISION` present, the action
also records that key's value, the source commit. It writes the value as the
`org.opencontainers.image.revision` annotation in the packaged `Chart.yaml`, with or
without `image`, and replaces a source annotation of that name. The value must be a full
lowercase Git commit name of 40 or 64 hex characters. Any other value fails the action.
`helm show chart` prints the annotation, but the rule does not copy it into the chart's
OCI manifest annotations.

The action reads the status file only with `stamp` in effect, so unstamped packages stay
cached when it changes. The application source root's `--config=stamp` sets
`STABLE_NRO_REVISION` to HEAD when no file differs from it and no untracked file exists.
Git-ignored files do not count. The same configuration sets `STABLE_NRO_VERSION` when
that clean HEAD also carries a `vX.Y.Z` or `vX.Y.Z-rc.N` tag. In any other root module,
print them from your own `--workspace_status_command`.

The action stages `srcs` at their repository-relative paths and packages them with
`SOURCE_DATE_EPOCH=0` and isolated Helm directories. The chart's `.helmignore` applies to
`srcs`, and files outside `srcs` never reach the package. It runs no
`helm dependency update`, so a chart with dependencies must vendor them among `srcs` under
its `charts/` directory. Archives with subcharts are sorted reproducibly.

Outputs: `<name>.tgz` by default, and `<name>.chart.json` in output group `metadata`, the
packaged `Chart.yaml` converted to JSON by the pinned yq. The rule returns `NroChartInfo`.

## nro_helm_oci

This rule stores one package as a native Helm chart OCI manifest, the form `helm push`
stores. The rule accepts one attribute:

| Attribute | Type | Meaning |
| --- | --- | --- |
| `chart` | Label, required | An `nro_helm_package` target |

The manifest's config blob is the package's `.chart.json`, with media type
`application/vnd.cncf.helm.config.v1+json`. Its only layer is the exact `.tgz`, with
media type `application/vnd.cncf.helm.chart.content.v1.tar+gzip` and the title
`<chart>-<version>.tgz`. Manifest annotations carry the chart name and version, plus
the description when it is not empty.

The layout's `index.json` lists the chart manifest. It adds
`org.opencontainers.image.ref.name` only when the version in
[tag form](#runtime-flags) is a valid registry tag of at most 128 characters. Otherwise,
select the manifest by the digest in `<name>.digest`.

Outputs: `<name>/` (output group `layout`) and `<name>.digest` (output group `digest`),
the manifest digest. The rule returns `NroOciInfo` and the package's `NroChartInfo`.

## nro_oci_bundle

This rule combines chart manifests and up to one container image in an OCI image index.
It takes these attributes:

| Attribute | Type | Meaning |
| --- | --- | --- |
| `charts` | Labels, required, not empty | `nro_helm_oci` targets with distinct chart names; each provides `NroOciInfo` and `NroChartInfo` |
| `image` | Label | A target, such as an `oci_image` or `oci_image_index` target, whose only default output is an OCI image layout directory. The layout has one root: an image manifest or an image index, with an OCI or Docker media type. Its default runfiles are action inputs |
| `image_acquisition` | String | How you got the image, as the provenance declares it. `supplied`, the default, covers any layout given to the rule. `local-build-target` declares an image built in the same Bazel build. Values other than `supplied` need `image` |

`image_acquisition` is a declaration. It does not show that the image corresponds to any
source.

The image root must reach runnable images only. An image manifest needs a container image
config. An image index must name at least one child, an image manifest or image index,
whose platform `os` is not `unknown`. Each such child must meet the same rule. A child
whose platform `os` is `unknown`, the convention for attestation manifests, is exempt.
The bundle copies exempt children, and any other content the image root reaches,
unchanged.

The same action writes three default outputs:

- `<name>/`, output group `layout`: the OCI image layout.
- `<name>.digest`, output group `digest`: the bundle digest.
- `<name>.provenance.json`, output group `provenance`: the unsigned
  [provenance statement](bundle-format.md#provenance-statement).

The statement is not part of the layout and does not change the bundle digest. The rule
returns `NroOciInfo` and `NroProvenanceInfo`.

[OCI bundle format](bundle-format.md#oci-bundle-format) describes the result. The build
fails on input that breaks it or the attribute contracts above. With
`--remote_download_outputs=minimal`, pass `--remote_download_outputs=toplevel` to
download the outputs.

To bundle your own image, name your image index target:

```starlark
nro_oci_bundle(
    name = "charts_with_image_bundle",
    charts = [
        "@nro_helm//charts:remediation_orchestrator_oci",
        "@nro_helm//charts:remediation_orchestrator_bootstrap_oci",
    ],
    image = "//path/to/image:image_index",
)
```

To also preset the image in the charts' values, use
[nro_charts_with_image_bundle](#nro_charts_with_image_bundle) instead.

## nro_charts_with_image_bundle

This macro bundles both NRO charts with an image. It passes that image to the `image`
attribute of each chart's [nro_helm_package](#nro_helm_package). For example, with an
image index target:

```starlark
nro_charts_with_image_bundle(
    name = "charts_with_image_bundle",
    image = "//path/to/image:image_index",
)
```

The macro takes these arguments:

| Argument | Meaning |
| --- | --- |
| `name` | The bundle's name and the prefix of the generated chart targets |
| `image` | Required. As `nro_oci_bundle` `image` |
| `image_acquisition` | As `nro_oci_bundle` `image_acquisition`. Default: `supplied` |
| `stamp` | As `nro_helm_package` `stamp`, for both chart packages. Default: `-1` |
| Other keyword arguments | Common attributes of the bundle |

The charts and the bundle read the same `image` label, so the preset digest always
equals the digest of the bundle's image child. Of the other keyword arguments, `tags`,
`testonly`, and `visibility` also apply to the chart targets, which build the image too.

The macro declares these targets in the calling package:

| Target | Rule |
| --- | --- |
| `<name>_remediation_orchestrator_package` | `nro_helm_package` of `@nro_helm//charts:remediation_orchestrator_package_srcs` |
| `<name>_remediation_orchestrator_oci` | `nro_helm_oci` of that package |
| `<name>_remediation_orchestrator_bootstrap_package` | `nro_helm_package` of `@nro_helm//charts:remediation_orchestrator_bootstrap_package_srcs` |
| `<name>_remediation_orchestrator_bootstrap_oci` | `nro_helm_oci` of that package |
| `<name>` | `nro_oci_bundle` of both OCI layouts and `image` |

Both chart packages use the [version rules](#nro_helm_package). The default image tag
matches their shared chart version, with `+` written as `_`.

## nro_oci_attest

This macro declares an executable that signs a bundle's provenance statement with the
pinned Cosign when you `bazel run` it. The macro takes these arguments:

| Argument | Type | Meaning |
| --- | --- | --- |
| `name` | String, required | The executable's name |
| `bundle` | Label, required | An `nro_oci_bundle` target, which provides `NroOciInfo` and `NroProvenanceInfo` |
| Common attributes | Varies | Such as `tags` and `visibility` |

The macro also declares `<name>_launcher`, which writes `<name>_launcher.py` in the
calling package. Do not reuse either name for another target or file in that package.

Give the signing target of a bundle tagged `manual` the same tag, so that a wildcard
build does not build the bundle through it:

```starlark
nro_oci_attest(
    name = "charts_with_image_bundle_attest",
    bundle = ":charts_with_image_bundle",
    tags = ["manual"],
)
```

`bazel build` builds the launcher, a standard rules_python `py_binary`, and its runfiles:
Cosign, the bundle layout, its digest file, and its provenance statement. For a bundle with
an image, it also builds that image. Building signs nothing. Keys and other credentials
are runtime inputs, never Bazel build inputs or outputs.

The launcher runs on the root module's default Python toolchain, without a configuration
transition. The module's tests run it on Python 3.12. Stamping can change the bundle
between invocations, even with matching flags. To sign and publish one bundle, follow
[Sign and publish in one run](../operations/artifacts-publish.md#sign-and-publish-in-one-run).

A failed check prints `nro_oci_attest <bundle>: <reason>` and exits 1. Before Cosign
starts, `bazel run <target> -- <arguments>` checks the following:

- The digest file holds a sha256 digest, and the root index blob
  `<layout>/blobs/sha256/<hex>` has that hash and is an NRO root index
  ([OCI bundle format](bundle-format.md#oci-bundle-format)).
- The statement is an in-toto Statement v1 with predicate type
  `https://slsa.dev/provenance/v1` and exactly one subject with the digest file's sha256.
- No argument spells `--statement`, `--predicate`, `--type`, `--hash`, or
  `--new-bundle-format` in any form: `--flag`, `--flag=value`, `-flag`, or `-flag=value`.
- None of `COSIGN_STATEMENT`, `COSIGN_PREDICATE`, `COSIGN_TYPE`, `COSIGN_HASH`, and
  `COSIGN_NEW_BUNDLE_FORMAT` is set.

The environment check matches those exact names. Cosign also reads the dash spelling
`COSIGN_NEW-BUNDLE-FORMAT`, which the launcher does not refuse. Set to `false`, it makes
Cosign write a legacy signature file where a Sigstore bundle is expected, so keep it
unset.

The launcher then prints the subject digest to standard error. It changes to
`BUILD_WORKING_DIRECTORY`, so relative paths in your arguments resolve from where
`bazel run` started. Then it runs
`cosign attest-blob --statement <bundle name>.provenance.json <arguments>`. It exits with
Cosign's status and does not inspect what Cosign writes.

Cosign parses every other argument and needs `--bundle`, the Sigstore bundle to write. It
signs the statement's exact bytes in a DSSE envelope with payload type
`application/vnd.in-toto+json`. Every other environment variable, including
`COSIGN_PASSWORD` and OIDC or KMS credentials, reaches Cosign unchanged. The launcher adds
neither `--yes` nor `--signing-config`, so Cosign's defaults apply.

The launcher is not a Bazel action. It runs on your machine, outside the sandbox and the
action cache, so the `block-network` tag does not apply. It has the network access your
Cosign options need ([Network use](bazel-network.md#network-use)).
[Sign the bundle provenance](../operations/artifacts-sign.md#sign-the-bundle-provenance)
shows the signing and verification commands.

## nro_oci_publish

This macro declares an executable that copies a bundle's children to OCI registries with
the pinned ORAS when you `bazel run` it. The executable can sign the bundle's provenance
first. The macro takes these arguments:

| Argument | Type | Meaning |
| --- | --- | --- |
| `name` | String, required | The executable's name |
| `bundle` | Label, required | An `nro_oci_bundle` target, which provides `NroOciInfo` and `NroProvenanceInfo` |
| Common attributes | Varies | Such as `tags` and `visibility` |

As with [nro_oci_attest](#nro_oci_attest), give the target of a bundle tagged `manual`
the same tag.

Building and running the launcher work as for [nro_oci_attest](#nro_oci_attest), with
ORAS added to the runfiles. The macro declares the same `<name>_launcher` target and
`<name>_launcher.py` file. Building publishes and signs nothing. With `--sign`, one run
signs and publishes the bundle that this invocation built.

### Runtime flags

Run the target with these flags:

```text
bazel run <target> -- --registry <registry>/<prefix>
  [--image-repository <repository>] [--image-tag <tag>] [--chart-prefix <prefix>]
  [--bundle-repository <repository> [--bundle-tag <tag>]]
  [--plain-http] [--registry-config <path>]
  [--force] [--dry-run] [--summary-json <path>]
  [--sign -- <cosign attest-blob arguments>]
```

The *tag form* of a version writes `+` as `_`, because OCI tags cannot contain `+`. When
the charts do not share one version, there is no default tag. Give `--image-tag` for a
bundle with an image, and `--bundle-tag` with `--bundle-repository`.

The default bundle tag adds `-bundled` to the shared version's tag form for a bundle with
an image, and `-charts` for a chart-only bundle. For a digest version of the bundle's
image, it uses the source version's tag form followed by `-bundled-<hex>`. The default
image and bundle tags therefore differ:

| Shared chart version | Default image tag | Default bundle tag |
| --- | --- | --- |
| `0.11.0` | `0.11.0` | `0.11.0-bundled` |
| `0.1.0-<hex>` | `0.1.0-<hex>` | `0.1.0-bundled-<hex>` |
| `0.1.0`, chart-only bundle | None | `0.1.0-charts` |

The flags have these meanings:

| Flag | Meaning |
| --- | --- |
| `--registry` | Prefix of the default destinations: a registry host with an optional port and path. Required unless you give `--chart-prefix` and, for a bundle with an image, `--image-repository` |
| `--image-repository` | Image repository; default `<registry>/remediation-orchestrator`; refused for a bundle without an image |
| `--image-tag` | Image tag; default the charts' shared version in tag form; refused for a bundle without an image. Packages with `image` and no `app_version` use this default as their `appVersion` |
| `--chart-prefix` | Prefix of each chart repository; default `<registry>/charts` |
| `--bundle-repository` | Also push the root index to this repository |
| `--bundle-tag` | Root index tag; default the charts' shared version in tag form, then `-bundled` with an image or `-charts` without (see above); refused without `--bundle-repository` |
| `--plain-http` | Use HTTP for every registry: `--plain-http` for `oras resolve` and `oras manifest fetch`, `--to-plain-http` for `oras cp` |
| `--registry-config` | ORAS authentication file for every registry: `--registry-config` for `oras resolve` and `oras manifest fetch`, `--to-registry-config` for `oras cp` |
| `--force` | Overwrite destination tags that hold other digests |
| `--dry-run` | Print the plan; contact no registry and sign nothing |
| `--summary-json` | Write the published references and digests as JSON |
| `--sign` | Sign the provenance statement first. Cosign arguments follow `--` |

The destinations are:

- The image child, an image index or manifest, goes to `<image repository>:<image tag>`.
  A bundle without an image pushes no image.
- Each chart child goes to `<chart prefix>/<chart name>:<chart version in tag form>`,
  from the child's `org.opencontainers.image.title` and
  `org.opencontainers.image.version` annotations. The last path component is the chart
  name, so `helm pull oci://<chart prefix>/<chart name> --version <chart version>` finds
  it.
- With `--bundle-repository`, the root index goes to `<bundle repository>:<bundle tag>`.
  Container engines and Helm do not read it.

The run refuses two destinations whose references are spelled the same, before it signs
or contacts a registry.

Paths in `--registry-config`, `--summary-json`, and the Cosign arguments are relative to
where `bazel run` started (`BUILD_WORKING_DIRECTORY`).

### Order and conflicts

A run takes these steps and stops at the first failure, which prints
`nro_oci_publish <bundle>: <reason>` and exits 1:

1. Check the statement's subject against the bundle digest, as
   [nro_oci_attest](#nro_oci_attest) does, and then the flags. Arguments after `--`
   without `--sign` are an error. With `--sign`, the `nro_oci_attest` refusals of
   statement flags and `COSIGN_*` variables apply. The arguments must also include
   `--bundle <path>` exactly once.
2. Check the destinations. Here, the run refuses a `--summary-json` path that resolves to
   the same path as Cosign's `--bundle`, before signing or contacting a registry.
   `--dry-run` prints `plan <kind>: <digest> -> <reference>` for each destination and,
   with `--sign`, `plan signature: cosign attest-blob writes <path>`, and then stops.
3. With `--sign`, run
   `cosign attest-blob --statement <bundle name>.provenance.json <arguments after -->`.
   Cosign must write the `--bundle` file during this run, and the launcher checks that the
   file holds a DSSE envelope of the statement. A Cosign run that exits 0 without signing,
   such as one given `--help`, therefore publishes nothing. This holds even when the file
   exists from an earlier run.
4. Resolve every destination tag with `oras resolve`. The run plans a push to a missing tag
   or repository and marks a tag that holds the child's digest `unchanged`. If any tag holds
   another digest, the run lists every such tag and pushes nothing, unless `--force`
   marks them `overwritten`. Any other resolve failure, such as a refused login or a
   server error, stops the run. When the image tag already holds the image's digest, the
   run then verifies the image, as described below, before it pushes anything.
5. Push the image, then each chart, then the root index with
   `oras cp --from-oci-layout <layout>@<digest> <reference>`. Resolve each tag again to
   confirm the pushed digest. A pushed or overwritten image is verified before any chart.
   The image goes first because image-pinned charts reference it.

To verify the image, the run fetches its root manifest and, through the bundle's own
image indexes, each platform manifest by digest with `oras manifest fetch`. Each fetch
must return bytes whose SHA-256 digest is the expected one. Manifests whose platform OS
is `unknown`, such as attestations, are skipped, and no configs or layers are fetched.
A missing or different manifest stops the run, and the run does not repair it.

Each destination prints one line on standard output:
`<kind> <reference> <digest> <pushed|unchanged|overwritten>`. A failed push leaves
the destinations pushed before it in place. Rerunning with the same flags finishes an
unstamped publish, because the run skips unchanged tags. A stamped run can build a
different bundle. To finish a stamped publish, copy the remaining children of the bundle
you have with ORAS
([Publish artifacts to a registry](../operations/artifacts-publish.md#copy-a-chart-for-helm)).

The conflict check detects tags that already hold another digest before the run pushes
anything. It does not make tags immutable. The check runs before the copy, so two
publishers of the same tag at the same time can both pass it. The later copy wins. To
rule out overwrites, enable your registry's immutable-tag policy. You can also run one
publisher per version at a time, such as one CI job per version in a concurrency group.

### Summary JSON

`--dry-run` writes no summary. After a successful run, `--summary-json <path>` writes this
object:

```json
{
  "root": "<bundle digest>",
  "image": {"reference": "<repository>:<tag>", "digest": "sha256:<hex>", "status": "pushed"},
  "charts": [
    {
      "name": "remediation-orchestrator",
      "version": "<chart version>",
      "reference": "oci://<chart prefix>/remediation-orchestrator",
      "tag": "<chart version in tag form>",
      "digest": "sha256:<hex>",
      "status": "unchanged"
    }
  ],
  "bundle": null,
  "signature": "<Sigstore bundle path>"
}
```

`image` is `null` for a bundle without an image, `bundle` is `null` without
`--bundle-repository`, and `signature` is `null` without `--sign`. `status` is `pushed`,
`unchanged`, or `overwritten`.

### Credentials and network

The publish flags accept no registry passwords or tokens. ORAS reads its usual
credential store, filled by `oras login` or `docker login`, or the file named by
`--registry-config`. Cosign reads its usual environment, as under `nro_oci_attest`.
Cosign arguments after `--` can carry credentials, so give `--identity-token` a file
path instead of a token. Like `nro_oci_attest`, the launcher runs outside Bazel actions.
It contacts the registries you name and the services your Cosign options need
([Network use](bazel-network.md#network-use)).
[Publish with Bazel](../operations/artifacts-publish.md#publish-with-bazel) shows the commands.

## Providers

The providers have these fields:

| Provider | Field | Value |
| --- | --- | --- |
| `NroChartInfo` | `archive` | File: the Helm package (`.tgz`) |
| `NroChartInfo` | `metadata` | File: the package's `Chart.yaml` as a JSON object |
| `NroOciInfo` | `layout` | Directory: the OCI image layout |
| `NroOciInfo` | `digest_file` | File: the root manifest or index digest, `sha256:<hex>` and a newline |
| `NroProvenanceInfo` | `statement` | File: the bundle's `<name>.provenance.json` |

The `metadata` JSON holds the effective name, version, and optional `appVersion`. The
`statement` file is the unsigned provenance statement as compact JSON.

## Action environment

Each action runs a Python program on the module's Python 3.12 toolchain. It uses the
default shell environment, because the rules_python launcher can look up `python3` on
`PATH`. The actions read only declared inputs and request the `block-network` tag
([Network use](bazel-network.md#network-use)). On the machine that runs them, the module's
tests check that two packaging actions write identical archives and two chart layout
actions write the same manifest digest. They do not check output across platforms.

## Next steps

- Read the bundle layout and its provenance statement:
  [Bundle and provenance formats](bundle-format.md).
- Check what the rules and the signing and publishing launchers contact:
  [Bazel network use](bazel-network.md).
- Add `nro_helm` to your module: [Add the module](../../BAZEL.md#add-the-module).
