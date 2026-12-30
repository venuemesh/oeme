#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# GRAFANA_ADMIN_PASSWORD=... ./up.sh [--host]: Prometheus :9090, Grafana :3000, --host a node
# exporter. The password may be in .env instead; every port listens on 127.0.0.1 only.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

if [ -z "${GRAFANA_ADMIN_PASSWORD:-}" ] && ! grep -Eq '^(export +)?GRAFANA_ADMIN_PASSWORD *=.' .env 2>/dev/null; then
  echo "Grafana's admin password is not set: export GRAFANA_ADMIN_PASSWORD, or write" >&2
  echo "GRAFANA_ADMIN_PASSWORD=... into $HERE/.env" >&2
  exit 1
fi

PROFILES=()
if [ "${1:-}" = "--host" ]; then
  PROFILES=(--profile host)
fi

"$HERE/check.sh"
docker compose "${PROFILES[@]}" up --detach

echo
echo "Prometheus: http://127.0.0.1:${PROMETHEUS_PORT:-9090}  (targets: /targets, alerts: /alerts)"
echo "Grafana:    http://127.0.0.1:${GRAFANA_PORT:-3000}  (dashboard \"Exchange core\")"
echo "Cores scraped: prometheus/targets/oeme.yml"
