#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs a command in the development container: ./dev.sh build-image | shell | <command...>
# DEV_PUBLISH=host:container publishes a port, e.g. DEV_PUBLISH=9464:9464 for Prometheus.
set -euo pipefail

IMAGE="oeme-dev:1"
CCACHE_VOLUME="oeme-ccache"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Docker Desktop wants Windows paths for bind mounts; cygpath exists only under Windows.
if command -v cygpath >/dev/null 2>&1; then
  HOST_DIR="$(cygpath -w "$HERE")"
  BUILD_CONTEXT="$(cygpath -w "$HERE/docker")"
  DOCKERFILE="$(cygpath -w "$HERE/docker/Dockerfile")"
else
  HOST_DIR="$HERE"
  BUILD_CONTEXT="$HERE/docker"
  DOCKERFILE="$HERE/docker/Dockerfile"
fi

# Stop Git Bash from rewriting container-side absolute paths into host paths.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'

build_image() {
  docker build --tag "$IMAGE" --file "$DOCKERFILE" "$BUILD_CONTEXT"
}

if [ "${1:-}" = "build-image" ]; then
  build_image
  exit 0
fi

if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "dev.sh: image $IMAGE not found, building it once" >&2
  build_image
fi

if [ "$#" -eq 0 ] || [ "${1:-}" = "shell" ]; then
  set -- bash
fi

TTY_FLAGS=()
if [ -t 0 ] && [ -t 1 ]; then
  TTY_FLAGS=(--interactive --tty)
fi

PUBLISH_FLAGS=()
if [ -n "${DEV_PUBLISH:-}" ]; then
  PUBLISH_FLAGS=(--publish "$DEV_PUBLISH")
fi

# seccomp=unconfined: Docker's default profile denies TSan's personality(ADDR_NO_RANDOMIZE).
# safe.directory: root in the container, the checkout someone else's, and git refuses it otherwise.
exec docker run --rm "${TTY_FLAGS[@]}" "${PUBLISH_FLAGS[@]}" \
  --security-opt seccomp=unconfined \
  --env GIT_CONFIG_COUNT=1 --env GIT_CONFIG_KEY_0=safe.directory --env GIT_CONFIG_VALUE_0=/work \
  --volume "${HOST_DIR}:/work" \
  --volume "${CCACHE_VOLUME}:/ccache" \
  --workdir /work \
  "$IMAGE" "$@"
