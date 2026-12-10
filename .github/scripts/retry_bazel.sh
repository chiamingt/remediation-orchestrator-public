#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -eu

# Reuse the same repository cache so a retry downloads only the missing packages.
for delay in 30 60; do
  if "$@"; then
    exit 0
  else
    status=$?
  fi
  echo "Bazel exited with status ${status}. Retrying in ${delay}s." >&2
  sleep "${delay}"
done
exec "$@"
