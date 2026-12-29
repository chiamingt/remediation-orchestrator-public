#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Historical source may contain its own workflow helpers and build commands.
# Only send it a clean Git archive and the inputs needed for this single build.
set -euo pipefail
: "${SOURCE_SHA:?}" "${VERSION:?}" "${RUNNER_TEMP:?}"
[[ "$SOURCE_SHA" =~ ^[0-9a-f]{40}$ && "$VERSION" =~ ^[0-9][-0-9a-z.]+$ ]]

# Use the selected version even when main, an RC and its promotion share HEAD.
# The commit time keeps retries independent of the runner's wall clock.
stamp="$(git show -s --format=%cI "$SOURCE_SHA")"
stamp_utc="$(date -u -d "$stamp" +%Y-%m-%dT%H:%M:%SZ)"
cat >"$RUNNER_TEMP/status" <<EOF
#!/bin/sh
cat <<'STATUS'
STABLE_DATE $stamp_utc
STABLE_NRO_REVISION $SOURCE_SHA
STABLE_NRO_VERSION $VERSION
STABLE_GIT_COMMIT $SOURCE_SHA
STABLE_GIT_TAG v$VERSION
STABLE_GIT_COMMIT_TIMESTAMP $stamp
STATUS
EOF
curl --fail --location --retry 3 --output "$RUNNER_TEMP/bazelisk" \
	https://github.com/bazelbuild/bazelisk/releases/download/v1.29.0/bazelisk-linux-amd64
echo "5a408715e932c0250d28bd84555f12edbf70117de42f9181691c736eacc4a992  $RUNNER_TEMP/bazelisk" | sha256sum --check -
chmod +x "$RUNNER_TEMP/status" "$RUNNER_TEMP/bazelisk"
mkdir "$RUNNER_TEMP/bundle"

# Same Ubuntu base as @ubuntu_noble. Build the tool environment without
# sending any checkout, runner credentials or build context to the daemon.
builder="$(
	docker build --quiet - <<'DOCKERFILE'
FROM public.ecr.aws/docker/library/ubuntu@sha256:fe81560990fae86dc4743202b2cb4d3df98d0bcf949173cecef15ce1127ef852
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    build-essential ca-certificates curl file git patch python3 unzip xz-utils zip
DOCKERFILE
)"

# No Docker socket, Actions command files, writable checkout, shared cache or
# public artifact upload. Ignore workflow commands embedded in build output.
marker="$(cat /proc/sys/kernel/random/uuid)"
echo "::stop-commands::$marker"
trap 'echo "::$marker::"' EXIT
git archive --format=tar "$SOURCE_SHA" |
	docker run --rm -i --cap-drop=ALL --security-opt=no-new-privileges \
		--user "$(id -u):$(id -g)" --env HOME=/tmp/home --env USER=builder --env LANG=C.UTF-8 --env DO_NOT_TRACK=1 \
		--volume "$RUNNER_TEMP/bazelisk:/usr/local/bin/bazelisk:ro" \
		--volume "$RUNNER_TEMP/status:/usr/local/bin/status:ro" \
		--volume "$RUNNER_TEMP/bundle:/output" \
		"$builder" bash -euo pipefail -c '
			mkdir -p "$HOME" /tmp/source
			cd /tmp/source
			tar -xf -
			# The numeric build UID may have no passwd entry; tools still need a home.
			bazelisk --batch --output_user_root=/tmp/bazel --nosystem_rc --nohome_rc \
				test --nobuild_tests_only --config=download-retries --lockfile_mode=error \
				--remote_cache= --remote_executor= --bes_backend= --noremote_upload_local_results \
				--action_env=HOME=/tmp/home \
				--stamp --workspace_status_command=/usr/local/bin/status \
				//cmd/maestro:maestro_image_test //cmd/agent:agent_image_test \
				//:flat_registry_bundle //:relay_agent_flat_registry_bundle
			cp -RL out/bin/{flat_registry_bundle,relay_agent_flat_registry_bundle}{,.digest,.provenance.json} /output/
		'
