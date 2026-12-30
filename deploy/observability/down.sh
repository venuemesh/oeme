#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Takes Prometheus and Grafana down: ./down.sh [--volumes], --volumes forgetting what they stored.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

# docker compose reads the whole file, Grafana's required password too, even to take it down.
export GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD:-not-needed-to-stop}"

if [ "${1:-}" = "--volumes" ]; then
  docker compose --profile host down --volumes
else
  docker compose --profile host down
fi
